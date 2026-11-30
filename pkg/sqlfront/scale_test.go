package sqlfront_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gms "github.com/dolthub/go-mysql-server/sql"

	"github.com/chronomq/chronomq/pkg/chronomq"
	"github.com/chronomq/chronomq/pkg/sqlfront"
)

// TestScale measures the SQL frontend against a large in-memory queue: query
// latency, allocation per query, lock hold times, and how long concurrent
// AddJobLocked calls stall while a query runs.
//
// It is skipped unless SQLFRONT_BENCH_JOBS is set. Run it with `make sql-bench JOBS=1000000`
// or directly:
//
//	SQLFRONT_BENCH_JOBS=1000000 go test -run TestScale -v -count=1 -timeout 60m ./pkg/sqlfront
//
// Optional settings:
//
//	SQLFRONT_BENCH_BODY   job body size in bytes (default 512)
//	SQLFRONT_BENCH_SPREAD trigger times spread over this duration from now (default 24h);
//	                      1% of jobs are placed up to 10m in the past
//	SQLFRONT_BENCH_SPOKE  hub spoke span (default 10s, the server default)
//	SQLFRONT_BENCH_GOGC   GC percent during measurement (default 5, the server default)
//	SQLFRONT_BENCH_RUNS   runs per query; the median is reported (default 3)
//	SQLFRONT_BENCH_QUERY  only run queries whose name contains this string
//
// Queries run in-process against the engine, so wire encoding is not included.
func TestScale(t *testing.T) {
	n := envInt(t, "SQLFRONT_BENCH_JOBS", 0)
	if n <= 0 {
		t.Skip("set SQLFRONT_BENCH_JOBS to run")
	}
	bodySize := envInt(t, "SQLFRONT_BENCH_BODY", 512)
	spread := envDuration(t, "SQLFRONT_BENCH_SPREAD", 24*time.Hour)
	spokeSpan := envDuration(t, "SQLFRONT_BENCH_SPOKE", 10*time.Second)
	gogc := envInt(t, "SQLFRONT_BENCH_GOGC", 5)
	runs := envInt(t, "SQLFRONT_BENCH_RUNS", 3)
	only := os.Getenv("SQLFRONT_BENCH_QUERY")

	// ---- load ----
	hub := chronomq.NewHub(&chronomq.HubOpts{SpokeSpan: spokeSpan, MaxCFSize: uint(2 * n)})
	// start the schedule after the load so jobs don't fall into the past spoke while loading
	now := time.Now().Add(time.Duration(n/100_000+1) * time.Second)
	step := spread / time.Duration(n)
	loadStart := time.Now()
	for i := 0; i < n; i++ {
		var at time.Time
		if i%100 == 0 {
			at = now.Add(-time.Duration(i%600) * time.Second)
		} else {
			at = now.Add(step * time.Duration(i))
		}
		if err := hub.AddJobLocked(chronomq.NewJob("job-"+strconv.Itoa(i), at, make([]byte, bodySize))); err != nil {
			t.Fatal(err)
		}
	}
	loadTime := time.Since(loadStart)

	debug.SetGCPercent(gogc)
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	report := &strings.Builder{}
	fmt.Fprintf(report, "\njobs=%d body=%dB spread=%s spoke=%s GOGC=%d runs=%d cpus=%d\n",
		n, bodySize, spread, spokeSpan, gogc, runs, runtime.NumCPU())
	fmt.Fprintf(report, "load=%s heap=%dMB\n", loadTime.Round(time.Millisecond), ms.HeapAlloc>>20)

	// ---- lock hold times ----
	start := time.Now()
	views := hub.SpokeViews()
	listTime := time.Since(start)
	// time copying the largest spoke (median of 5): that is the longest the spoke lock is held
	largest := views[0]
	for _, v := range views {
		if v.JobCount > largest.JobCount {
			largest = v
		}
	}
	var copies latencies
	for i := 0; i < 5; i++ {
		s := time.Now()
		largest.Jobs()
		copies = append(copies, time.Since(s))
	}
	sort.Slice(copies, func(i, j int) bool { return copies[i] < copies[j] })
	fmt.Fprintf(report, "spokes=%d past_spoke_jobs=%d\n", len(views), views[0].JobCount)
	fmt.Fprintf(report, "hub lock held to list spokes: %s\n", listTime.Round(time.Microsecond))
	fmt.Fprintf(report, "spoke lock held to copy largest spoke (%s, %d jobs): %s\n", largest.Kind, largest.JobCount, copies.p(50))

	// ---- writer latency with no query running ----
	base := measureWriter(hub, func() { time.Sleep(time.Second) })
	fmt.Fprintf(report, "AddJobLocked with no query running: p50=%s p99=%s max=%s\n\n", base.p(50), base.p(99), base.max())

	// ---- queries ----
	ts := func(d time.Duration) string { return now.Add(d).UTC().Format("2006-01-02 15:04:05.000000") }
	queries := []struct{ name, q string }{
		{"count all", "SELECT COUNT(*) FROM jobs"},
		{"count overdue (trigger_at index)", "SELECT COUNT(*) FROM jobs WHERE trigger_at <= UTC_TIMESTAMP(6)"},
		{"count 1-minute window (trigger_at index)", fmt.Sprintf("SELECT COUNT(*) FROM jobs WHERE trigger_at >= '%s' AND trigger_at < '%s'", ts(spread/2), ts(spread/2+time.Minute))},
		{"id point lookup", fmt.Sprintf("SELECT id, trigger_at FROM jobs WHERE id = 'job-%d'", n/2)},
		{"id IN 3", fmt.Sprintf("SELECT id FROM jobs WHERE id IN ('job-1', 'job-%d', 'job-%d')", n/3, n-1)},
		{"next 5 due after now (index + sort)", fmt.Sprintf("SELECT id, trigger_at FROM jobs WHERE trigger_at >= '%s' ORDER BY trigger_at LIMIT 5", ts(0))},
		{"latest 5 (full scan + top-N)", "SELECT id, trigger_at FROM jobs ORDER BY trigger_at DESC LIMIT 5"},
		{"group by spoke_kind", "SELECT spoke_kind, COUNT(*), SUM(body_size) FROM jobs GROUP BY spoke_kind"},
		{"group by hour", "SELECT HOUR(trigger_at) h, COUNT(*) FROM jobs GROUP BY h ORDER BY h"},
		{"select * limit 100", "SELECT * FROM jobs LIMIT 100"},
		{"spokes by kind", "SELECT kind, COUNT(*), SUM(job_count) FROM spokes GROUP BY kind"},
	}

	engine := sqlfront.NewEngine(hub, 0)
	fmt.Fprintf(report, "%-42s %10s %10s %10s %12s %12s\n", "query", "rows", "median", "alloc/run", "add p99", "add max")
	for _, q := range queries {
		if only != "" && !strings.Contains(q.name, only) {
			continue
		}
		var (
			times []time.Duration
			alloc uint64
			rows  int
		)
		writer := measureWriter(hub, func() {
			for r := 0; r < runs; r++ {
				var m0, m1 runtime.MemStats
				runtime.ReadMemStats(&m0)
				s := time.Now()
				rows = runQuery(t, engine, q.q)
				times = append(times, time.Since(s))
				runtime.ReadMemStats(&m1)
				alloc += m1.TotalAlloc - m0.TotalAlloc
			}
		})
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		fmt.Fprintf(report, "%-42s %10d %10s %9dMB %12s %12s\n", q.name, rows,
			times[len(times)/2].Round(time.Millisecond), alloc/uint64(runs)>>20, writer.p(99), writer.max())
	}
	t.Log(report.String())
}

func runQuery(t *testing.T, e interface {
	Query(*gms.Context, string) (gms.Schema, gms.RowIter, *gms.QueryFlags, error)
}, q string) int {
	ctx := gms.NewContext(context.Background(), gms.WithSession(gms.NewBaseSession()))
	ctx.SetCurrentDatabase(sqlfront.DatabaseName)
	_, it, _, err := e.Query(ctx, q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	n := 0
	for {
		_, err := it.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		n++
	}
	if err := it.Close(ctx); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

type latencies []time.Duration

func (l latencies) p(pct int) time.Duration {
	if len(l) == 0 {
		return 0
	}
	return l[(len(l)-1)*pct/100].Round(time.Microsecond)
}

func (l latencies) max() time.Duration { return l.p(100) }

// measureWriter adds and cancels jobs in a loop while during runs, and returns
// the sorted AddJobLocked latencies.
func measureWriter(hub *chronomq.Hub, during func()) latencies {
	var (
		wg   sync.WaitGroup
		out  latencies
		stop = make(chan struct{})
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			id := "bench-writer-" + strconv.Itoa(i)
			j := chronomq.NewJob(id, time.Now().Add(time.Duration(i%3600)*time.Second), nil)
			s := time.Now()
			_ = hub.AddJobLocked(j)
			out = append(out, time.Since(s))
			_, _ = hub.CancelJobLocked(id)
			time.Sleep(100 * time.Microsecond)
		}
	}()
	during()
	close(stop)
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func envInt(t *testing.T, key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(strings.ReplaceAll(v, "_", ""))
	if err != nil {
		t.Fatalf("%s: %v", key, err)
	}
	return n
}

func envDuration(t *testing.T, key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		t.Fatalf("%s: %v", key, err)
	}
	return d
}
