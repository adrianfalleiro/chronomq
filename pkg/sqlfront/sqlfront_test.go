package sqlfront_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	gms "github.com/dolthub/go-mysql-server/sql"
	_ "github.com/go-sql-driver/mysql"
	. "github.com/onsi/ginkgo"
	. "github.com/onsi/ginkgo/extensions/table"
	. "github.com/onsi/gomega"

	"github.com/chronomq/chronomq/pkg/chronomq"
	"github.com/chronomq/chronomq/pkg/sqlfront"
)

const password = "test-password"

func ctx() context.Context { return context.Background() }

func dsn(addr, user, pass string) string {
	return fmt.Sprintf("%s:%s@tcp(%s)/chronomq?parseTime=true", user, pass, addr)
}

func queryStrings(db *sql.DB, q string, args ...interface{}) [][]string {
	rows, err := db.Query(q, args...)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), q)
	defer rows.Close()
	cols, _ := rows.Columns()
	var out [][]string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		ExpectWithOffset(1, rows.Scan(ptrs...)).To(Succeed())
		row := make([]string, len(cols))
		for i, v := range vals {
			row[i] = v.String
		}
		out = append(out, row)
	}
	ExpectWithOffset(1, rows.Err()).NotTo(HaveOccurred())
	return out
}

func queryInt(db *sql.DB, q string, args ...interface{}) int64 {
	var n int64
	ExpectWithOffset(1, db.QueryRow(q, args...).Scan(&n)).To(Succeed(), q)
	return n
}

var _ = Describe("SQL frontend", func() {
	var (
		hub   *chronomq.Hub
		srv   *sqlfront.Server
		db    *sql.DB
		base  time.Time // now, truncated: the past spoke holds jobs before it
		sched time.Time // scheduled jobs start here, far enough out that none become due mid-test
	)

	BeforeEach(func() {
		hub = chronomq.NewHub(&chronomq.HubOpts{SpokeSpan: 10 * time.Second})
		base = time.Now().Truncate(time.Second)
		sched = base.Add(time.Hour)
		// 5 jobs in the past spoke, 45 spread 3s apart from sched+3s across ~14 future spokes
		for i := 0; i < 50; i++ {
			at := sched.Add(time.Duration(i-4) * 3 * time.Second)
			if i < 5 {
				at = base.Add(-time.Duration(i+1) * time.Minute)
			}
			body := fmt.Sprintf(`{"n":%d}`, i)
			Expect(hub.AddJobLocked(chronomq.NewJob(fmt.Sprintf("job-%02d", i), at, []byte(body)))).To(Succeed())
		}

		var err error
		srv, err = sqlfront.Start(hub, sqlfront.Config{Addr: "127.0.0.1:0", Password: password})
		Expect(err).NotTo(HaveOccurred())
		db, err = sql.Open("mysql", dsn(srv.Addr(), sqlfront.DefaultUser, password))
		Expect(err).NotTo(HaveOccurred())
	})

	AfterEach(func() {
		db.Close()
		srv.Close()
	})

	Describe("tables", func() {
		It("lists its tables", func() {
			Expect(queryStrings(db, "SHOW TABLES")).To(ConsistOf([]string{"hub_stats"}, []string{"jobs"}, []string{"spokes"}))
		})

		It("reports hub stats", func() {
			Expect(queryStrings(db, "SELECT current_jobs, removed_jobs FROM hub_stats")).To(Equal([][]string{{"50", "0"}}))
		})

		It("reports spokes", func() {
			Expect(queryInt(db, "SELECT SUM(job_count) FROM spokes")).To(Equal(int64(50)))
			Expect(queryStrings(db, "SELECT job_count FROM spokes WHERE kind = 'past'")).To(Equal([][]string{{"5"}}))
		})

		It("returns every job with its fields", func() {
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs")).To(Equal(int64(50)))

			var (
				id, kind, spokeID string
				at                time.Time
				body              []byte
				size              int64
			)
			Expect(db.QueryRow("SELECT id, trigger_at, body, body_size, spoke_kind, spoke_id FROM jobs ORDER BY trigger_at DESC LIMIT 1").
				Scan(&id, &at, &body, &size, &kind, &spokeID)).To(Succeed())
			Expect(id).To(Equal("job-49"))
			Expect(at).To(BeTemporally("~", sched.Add(45*3*time.Second), time.Millisecond))
			Expect(string(body)).To(Equal(`{"n":49}`))
			Expect(size).To(Equal(int64(len(body))))
			Expect(kind).To(Equal("scheduled"))
			Expect(spokeID).NotTo(BeEmpty())
		})

		It("supports JSON functions on a cast body", func() {
			Expect(queryStrings(db, "SELECT JSON_EXTRACT(CAST(body AS CHAR), '$.n') FROM jobs WHERE id = 'job-07'")).
				To(Equal([][]string{{"7"}}))
		})

		It("joins jobs to spokes", func() {
			Expect(queryStrings(db, "SELECT s.kind, COUNT(*) FROM jobs j JOIN spokes s ON j.spoke_id = s.spoke_id GROUP BY s.kind ORDER BY s.kind")).
				To(Equal([][]string{{"past", "5"}, {"scheduled", "45"}}))
		})

		It("reflects dequeues and cancels", func() {
			Expect(hub.NextLocked()).NotTo(BeNil())
			_, err := hub.CancelJobLocked("job-30")
			Expect(err).To(BeNil())
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs")).To(Equal(int64(48)))
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs WHERE id = 'job-30'")).To(BeZero())
		})
	})

	Describe("indexes", func() {
		// explain plans q in-process; EXPLAIN over the wire returns MySQL-style rows in v0.20.0
		explain := func(q string) string {
			c := gms.NewContext(context.Background(), gms.WithSession(gms.NewBaseSession()))
			c.SetCurrentDatabase(sqlfront.DatabaseName)
			_, it, _, err := sqlfront.NewEngine(hub, 0).Query(c, "EXPLAIN PLAN "+q)
			Expect(err).NotTo(HaveOccurred())
			rows, err := gms.RowIterToRows(c, it)
			Expect(err).NotTo(HaveOccurred())
			var lines []string
			for _, r := range rows {
				lines = append(lines, r[0].(string))
			}
			return strings.Join(lines, "\n")
		}
		ids := func(rows [][]string) []string {
			var out []string
			for _, r := range rows {
				out = append(out, r[0])
			}
			return out
		}

		It("looks up jobs by id", func() {
			Expect(explain("SELECT id FROM jobs WHERE id = 'job-03'")).To(ContainSubstring("IndexedTableAccess(jobs)"))
			Expect(explain("SELECT id FROM jobs WHERE id IN ('job-03', 'job-42')")).To(ContainSubstring("IndexedTableAccess(jobs)"))
			Expect(ids(queryStrings(db, "SELECT id FROM jobs WHERE id IN ('job-42', 'job-03', 'nope')"))).
				To(ConsistOf("job-03", "job-42"))
		})

		It("prunes spokes on trigger_at ranges and still returns exact results", func() {
			from := sched.UTC().Add(30 * time.Second)
			to := sched.UTC().Add(60 * time.Second)
			Expect(explain("SELECT COUNT(*) FROM jobs WHERE trigger_at >= '" + from.Format("2006-01-02 15:04:05") + "'")).
				To(ContainSubstring("IndexedTableAccess(jobs)"))

			// jobs 5..49 trigger at sched + (i-4)*3s, so [30s, 60s) holds i = 14..23
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs WHERE trigger_at >= ? AND trigger_at < ?", from, to)).To(Equal(int64(10)))
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs WHERE trigger_at < ?", base.UTC())).To(Equal(int64(5)))
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs WHERE trigger_at > ?", sched.UTC().Add(time.Hour))).To(BeZero())
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs WHERE trigger_at < ? OR trigger_at >= ?", base.UTC(), to)).To(Equal(int64(5 + 26)))
		})

		// GMS drops the Sort above an index lookup, so lookups must return rows in index order.
		DescribeTable("returns ORDER BY results in order",
			func(q string, want ...string) {
				Expect(ids(queryStrings(db, q, base.UTC()))).To(Equal(want))
			},
			Entry("trigger_at range asc", "SELECT id FROM jobs WHERE trigger_at >= ? ORDER BY trigger_at LIMIT 3", "job-05", "job-06", "job-07"),
			Entry("trigger_at range desc", "SELECT id FROM jobs WHERE trigger_at >= ? ORDER BY trigger_at DESC LIMIT 3", "job-49", "job-48", "job-47"),
			Entry("trigger_at past asc", "SELECT id FROM jobs WHERE trigger_at < ? ORDER BY trigger_at", "job-04", "job-03", "job-02", "job-01", "job-00"),
			Entry("full scan asc", "SELECT id FROM jobs WHERE ? IS NOT NULL ORDER BY trigger_at LIMIT 2", "job-04", "job-03"),
			Entry("id points asc", "SELECT id FROM jobs WHERE id IN ('job-42', 'job-03', 'job-17') AND ? IS NOT NULL ORDER BY id", "job-03", "job-17", "job-42"),
			Entry("id points desc", "SELECT id FROM jobs WHERE id IN ('job-42', 'job-03', 'job-17') AND ? IS NOT NULL ORDER BY id DESC", "job-42", "job-17", "job-03"),
			Entry("id range asc", "SELECT id FROM jobs WHERE id > 'job-45' AND ? IS NOT NULL ORDER BY id", "job-46", "job-47", "job-48", "job-49"),
			Entry("id range desc", "SELECT id FROM jobs WHERE id > 'job-45' AND ? IS NOT NULL ORDER BY id DESC", "job-49", "job-48", "job-47", "job-46"),
		)
	})

	Describe("trigger_at ordering", func() {
		It("merges past-spoke jobs with an expired scheduled spoke", func() {
			h := chronomq.NewHub(&chronomq.HubOpts{SpokeSpan: 50 * time.Millisecond})
			start := time.Now()
			// x lands in a scheduled spoke, then becomes due before anyone dequeues it
			Expect(h.AddJobLocked(chronomq.NewJob("x", start.Add(60*time.Millisecond), nil))).To(Succeed())
			time.Sleep(150 * time.Millisecond)
			// y is added already due, so it goes to the past spoke, yet triggers after x
			Expect(h.AddJobLocked(chronomq.NewJob("y", time.Now().Add(-10*time.Millisecond), nil))).To(Succeed())
			Expect(h.AddJobLocked(chronomq.NewJob("w", start.Add(-time.Minute), nil))).To(Succeed())
			Expect(h.AddJobLocked(chronomq.NewJob("z", start.Add(time.Hour), nil))).To(Succeed())

			s, err := sqlfront.Start(h, sqlfront.Config{Addr: "127.0.0.1:0", Password: password})
			Expect(err).NotTo(HaveOccurred())
			defer s.Close()
			c, err := sql.Open("mysql", dsn(s.Addr(), sqlfront.DefaultUser, password))
			Expect(err).NotTo(HaveOccurred())
			defer c.Close()

			q := "SELECT id, spoke_kind FROM jobs WHERE trigger_at >= ? ORDER BY trigger_at"
			Expect(queryStrings(c, q, start.UTC().Add(-time.Hour))).To(Equal([][]string{
				{"w", "past"}, {"x", "scheduled"}, {"y", "past"}, {"z", "scheduled"},
			}))
			Expect(queryStrings(c, q+" DESC", start.UTC().Add(-time.Hour))).To(Equal([][]string{
				{"z", "scheduled"}, {"y", "past"}, {"x", "scheduled"}, {"w", "past"},
			}))
		})

		It("matches a reference sort over random schedules", func() {
			h := chronomq.NewHub(&chronomq.HubOpts{SpokeSpan: time.Second})
			now := time.Now()
			r := rand.New(rand.NewSource(1))
			type job struct {
				id string
				at time.Time
			}
			var all []job
			for i := 0; i < 2000; i++ {
				at := now.Add(time.Duration(r.Int63n(int64(10*time.Minute))) + time.Minute)
				if i%5 == 0 {
					at = now.Add(-time.Duration(r.Int63n(int64(10 * time.Minute))))
				}
				if i%50 == 0 && i > 0 {
					at = all[i-1].at // ties are broken by id
				}
				j := job{fmt.Sprintf("r-%04d", i), at}
				all = append(all, j)
				Expect(h.AddJobLocked(chronomq.NewJob(j.id, j.at, nil))).To(Succeed())
			}
			sort.Slice(all, func(i, k int) bool {
				if !all[i].at.Equal(all[k].at) {
					return all[i].at.Before(all[k].at)
				}
				return all[i].id < all[k].id
			})
			var want []string
			for _, j := range all {
				want = append(want, j.id)
			}

			s, err := sqlfront.Start(h, sqlfront.Config{Addr: "127.0.0.1:0", Password: password})
			Expect(err).NotTo(HaveOccurred())
			defer s.Close()
			c, err := sql.Open("mysql", dsn(s.Addr(), sqlfront.DefaultUser, password))
			Expect(err).NotTo(HaveOccurred())
			defer c.Close()

			from := now.Add(-time.Hour).UTC()
			got := func(q string, args ...interface{}) []string {
				var out []string
				for _, r := range queryStrings(c, q, args...) {
					out = append(out, r[0])
				}
				return out
			}
			Expect(got("SELECT id FROM jobs WHERE trigger_at >= ? ORDER BY trigger_at, id", from)).To(Equal(want))
			Expect(got("SELECT id FROM jobs WHERE trigger_at >= ? ORDER BY trigger_at LIMIT 7", from)).To(Equal(want[:7]))

			rev := make([]string, len(want))
			for i := range want {
				rev[i] = want[len(want)-1-i]
			}
			Expect(got("SELECT id FROM jobs WHERE trigger_at >= ? ORDER BY trigger_at DESC, id DESC", from)).To(Equal(rev))

			// a window in the middle
			lo, hi := all[500].at.UTC(), all[1500].at.UTC()
			var mid []string
			for _, j := range all {
				if !j.at.Before(all[500].at) && j.at.Before(all[1500].at) {
					mid = append(mid, j.id)
				}
			}
			Expect(got("SELECT id FROM jobs WHERE trigger_at >= ? AND trigger_at < ? ORDER BY trigger_at, id", lo, hi)).To(Equal(mid))
		})

		It("labels the spoke being dequeued as current", func() {
			h := chronomq.NewHub(&chronomq.HubOpts{SpokeSpan: time.Hour})
			Expect(h.AddJobLocked(chronomq.NewJob("a", time.Now().Add(time.Minute), nil))).To(Succeed())
			Expect(h.AddJobLocked(chronomq.NewJob("b", time.Now().Add(3*time.Hour), nil))).To(Succeed())
			h.NextLocked() // nothing is due, but the hub picks its current spoke

			s, err := sqlfront.Start(h, sqlfront.Config{Addr: "127.0.0.1:0", Password: password})
			Expect(err).NotTo(HaveOccurred())
			defer s.Close()
			c, err := sql.Open("mysql", dsn(s.Addr(), sqlfront.DefaultUser, password))
			Expect(err).NotTo(HaveOccurred())
			defer c.Close()

			Expect(queryStrings(c, "SELECT id, spoke_kind FROM jobs ORDER BY id")).To(Equal([][]string{
				{"a", "current"}, {"b", "scheduled"},
			}))
		})
	})

	Describe("read-only guard", func() {
		It("rejects writes and DDL", func() {
			for _, q := range []string{
				"INSERT INTO jobs (id) VALUES ('x')",
				"UPDATE jobs SET body = 'x'",
				"DELETE FROM jobs WHERE id = 'job-01'",
				"CREATE TABLE t (a INT)",
				"DROP TABLE jobs",
				"CREATE DATABASE other",
				"CREATE USER 'eve'@'%' IDENTIFIED BY 'x'",
				"GRANT ALL ON *.* TO 'chronomq'@'%'",
			} {
				_, err := db.Exec(q)
				Expect(err).To(HaveOccurred(), q)
			}
			Expect(queryInt(db, "SELECT COUNT(*) FROM jobs")).To(Equal(int64(50)))
		})

		It("rejects file access and server-wide settings", func() {
			dir, err := os.MkdirTemp("", "sqlfront")
			Expect(err).NotTo(HaveOccurred())
			defer os.RemoveAll(dir)
			out := filepath.Join(dir, "out.txt")
			secret := filepath.Join(dir, "secret.txt")
			Expect(os.WriteFile(secret, []byte("secret"), 0600)).To(Succeed())

			for _, q := range []string{
				fmt.Sprintf("SELECT id FROM jobs INTO OUTFILE '%s'", out),
				fmt.Sprintf("SELECT id FROM jobs LIMIT 1 INTO DUMPFILE '%s'", out),
				fmt.Sprintf("SELECT LOAD_FILE('%s')", secret),
				fmt.Sprintf("SELECT id FROM jobs WHERE id = (SELECT LOAD_FILE('%s'))", secret),
				fmt.Sprintf("SELECT * FROM (SELECT LOAD_FILE('%s') AS f) t", secret),
				fmt.Sprintf("LOAD DATA INFILE '%s' INTO TABLE jobs", secret),
				"SET GLOBAL max_connections = 1",
				"SET @@global.max_connections = 1",
				"SET PERSIST max_connections = 1",
			} {
				_, err := db.Exec(q)
				Expect(err).To(HaveOccurred(), q)
			}
			Expect(out).NotTo(BeAnExistingFile())

			// prepared statements go through the same rule
			var b []byte
			err = db.QueryRow("SELECT LOAD_FILE(?)", secret).Scan(&b)
			Expect(err).To(HaveOccurred())
			Expect(string(b)).NotTo(Equal("secret"))
		})

		It("allows session settings and reading globals", func() {
			conn, err := db.Conn(ctx())
			Expect(err).NotTo(HaveOccurred())
			defer conn.Close()
			_, err = conn.ExecContext(ctx(), "SET SESSION sql_select_limit = 2")
			Expect(err).NotTo(HaveOccurred())
			_, err = conn.ExecContext(ctx(), "SET @x = 1")
			Expect(err).NotTo(HaveOccurred())
			Expect(queryInt(db, "SELECT @@global.max_connections")).To(BeNumerically(">=", 0))
			_, err = conn.ExecContext(ctx(), "SELECT id INTO @first FROM jobs WHERE id = 'job-07'")
			Expect(err).NotTo(HaveOccurred())
			var first string
			Expect(conn.QueryRowContext(ctx(), "SELECT @first").Scan(&first)).To(Succeed())
			Expect(first).To(Equal("job-07"))
		})
	})

	Describe("auth", func() {
		It("rejects a wrong password", func() {
			bad, err := sql.Open("mysql", dsn(srv.Addr(), sqlfront.DefaultUser, "wrong"))
			Expect(err).NotTo(HaveOccurred())
			defer bad.Close()
			Expect(bad.Ping()).NotTo(Succeed())
		})

		It("rejects an unknown user", func() {
			bad, err := sql.Open("mysql", dsn(srv.Addr(), "root", ""))
			Expect(err).NotTo(HaveOccurred())
			defer bad.Close()
			Expect(bad.Ping()).NotTo(Succeed())
		})

		It("refuses to start without a password unless anonymous access is allowed", func() {
			_, err := sqlfront.Start(hub, sqlfront.Config{Addr: "127.0.0.1:0"})
			Expect(err).To(MatchError(sqlfront.ErrNoPassword))

			anon, err := sqlfront.Start(hub, sqlfront.Config{Addr: "127.0.0.1:0", AllowAnonymous: true})
			Expect(err).NotTo(HaveOccurred())
			defer anon.Close()
			c, err := sql.Open("mysql", dsn(anon.Addr(), "anyone", ""))
			Expect(err).NotTo(HaveOccurred())
			defer c.Close()
			Expect(queryInt(c, "SELECT COUNT(*) FROM jobs")).To(Equal(int64(50)))
		})
	})

	Describe("limits", func() {
		It("times out long scans", func() {
			slow, err := sqlfront.Start(hub, sqlfront.Config{Addr: "127.0.0.1:0", Password: password, QueryTimeout: time.Nanosecond})
			Expect(err).NotTo(HaveOccurred())
			defer slow.Close()
			c, err := sql.Open("mysql", dsn(slow.Addr(), sqlfront.DefaultUser, password))
			Expect(err).NotTo(HaveOccurred())
			defer c.Close()

			_, err = c.Query("SELECT COUNT(*) FROM jobs")
			Expect(err).To(MatchError(ContainSubstring("timed out")))
		})
	})

	It("serves queries while the hub is busy", func() {
		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := fmt.Sprintf("busy-%d", i)
				_ = hub.AddJobLocked(chronomq.NewJob(id, time.Now().Add(time.Duration(i%40-10)*time.Second), []byte("x")))
				hub.NextLocked()
				if i%3 == 0 {
					_, _ = hub.CancelJobLocked(id)
				}
			}
		}()
		for i := 0; i < 50; i++ {
			queryInt(db, "SELECT COUNT(*) FROM jobs")
			queryStrings(db, "SELECT id FROM jobs WHERE id = ?", fmt.Sprintf("busy-%d", i))
			queryStrings(db, "SELECT kind, job_count FROM spokes")
		}
		close(stop)
		wg.Wait()
	})
})
