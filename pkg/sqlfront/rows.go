package sqlfront

import (
	"io"
	"sort"
	"time"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/chronomq/chronomq/pkg/chronomq"
)

// rowSource yields jobs, each with the spoke that holds it.
// The returned spoke pointer stays valid for the life of the source.
type rowSource interface {
	next() (chronomq.JobView, *chronomq.SpokeView, bool)
}

// jobIter turns a rowSource into sql rows, building only the projected columns.
type jobIter struct {
	cols     []int // projected columns; nil means all
	deadline time.Time
	src      rowSource
	n        int
}

func (it *jobIter) Next(ctx *sql.Context) (sql.Row, error) {
	if it.n%checkEvery == 0 {
		if err := checkQuery(ctx, it.deadline); err != nil {
			return nil, err
		}
	}
	j, s, ok := it.src.next()
	if !ok {
		return nil, io.EOF
	}
	it.n++

	if it.cols == nil {
		row := make(sql.Row, len(jobsSchema))
		for c := range row {
			row[c] = jobValue(c, &j, s)
		}
		return row, nil
	}
	row := make(sql.Row, len(it.cols))
	for i, c := range it.cols {
		row[i] = jobValue(c, &j, s)
	}
	return row, nil
}

func (it *jobIter) Close(*sql.Context) error { return nil }

func jobValue(col int, j *chronomq.JobView, s *chronomq.SpokeView) interface{} {
	switch col {
	case colID:
		return j.ID
	case colTriggerAt:
		return j.TriggerAt.UTC()
	case colBody:
		return j.Body
	case colBodySize:
		return int64(len(j.Body))
	case colPriority:
		return j.Pri
	case colTTRMillis:
		return j.TTR.Milliseconds()
	case colSpokeID:
		return s.ID
	case colSpokeKind:
		return string(s.Kind)
	}
	return nil
}

// ---- one spoke, unordered (full scans) ----

type spokeSource struct {
	jobs  []chronomq.JobView
	spoke *chronomq.SpokeView
	i     int
}

func (s *spokeSource) next() (chronomq.JobView, *chronomq.SpokeView, bool) {
	if s.i >= len(s.jobs) {
		return chronomq.JobView{}, nil, false
	}
	s.i++
	return s.jobs[s.i-1], s.spoke, true
}

// ---- jobs tagged with their spoke, materialized and sorted (id lookups) ----

type taggedSource struct {
	jobs   []chronomq.JobView
	spoke  []int32 // index into views, per job
	views  []chronomq.SpokeView
	i      int
	byTime bool
	desc   bool
}

func (s *taggedSource) next() (chronomq.JobView, *chronomq.SpokeView, bool) {
	if s.i >= len(s.jobs) {
		return chronomq.JobView{}, nil, false
	}
	s.i++
	return s.jobs[s.i-1], &s.views[s.spoke[s.i-1]], true
}

func (s *taggedSource) Len() int { return len(s.jobs) }
func (s *taggedSource) Swap(i, j int) {
	s.jobs[i], s.jobs[j] = s.jobs[j], s.jobs[i]
	s.spoke[i], s.spoke[j] = s.spoke[j], s.spoke[i]
}
func (s *taggedSource) Less(i, j int) bool {
	if s.desc {
		i, j = j, i
	}
	if s.byTime {
		return triggerLess(&s.jobs[i], &s.jobs[j])
	}
	return s.jobs[i].ID < s.jobs[j].ID // matches the column's binary collation
}

// idSource fetches point-lookup ids and returns them in id order.
func (t *jobsTable) idSource(ids []string, desc bool) rowSource {
	s := &taggedSource{desc: desc}
	for _, id := range ids {
		if j, v, ok := t.hub.FindJob(id); ok {
			s.jobs = append(s.jobs, j)
			s.spoke = append(s.spoke, int32(len(s.views)))
			s.views = append(s.views, v)
		}
	}
	sort.Sort(s)
	return s
}

// newSortedSource copies every job in views and sorts by col. Used for id range
// lookups, which have no structure to exploit.
func newSortedSource(views []chronomq.SpokeView, col int, desc bool) rowSource {
	s := &taggedSource{views: views, byTime: col == colTriggerAt, desc: desc}
	for vi := range views {
		for _, j := range views[vi].Jobs() {
			s.jobs = append(s.jobs, j)
			s.spoke = append(s.spoke, int32(vi))
		}
	}
	sort.Sort(s)
	return s
}

// ---- streaming trigger_at order ----

// triggerSource yields jobs in trigger_at order while copying one spoke at a time,
// so ORDER BY trigger_at LIMIT n stops after the first few spokes.
//
// Scheduled spokes cover disjoint [start, end) windows and every job lies inside
// its spoke's window (Spoke.AddJobLocked enforces this), so walking spokes in
// window order yields jobs in time order. The past spoke spans all time; its
// jobs are sorted once and merged in.
type triggerSource struct {
	desc bool

	past      []chronomq.JobView
	pastSpoke *chronomq.SpokeView
	pi        int

	spokes []chronomq.SpokeView // scheduled spokes in window order
	si     int
	cur    []chronomq.JobView
	ci     int
}

func newTriggerSource(views []chronomq.SpokeView, desc bool) rowSource {
	s := &triggerSource{desc: desc}
	for i := range views {
		if views[i].Kind == chronomq.SpokeKindPast {
			s.pastSpoke = &views[i]
			s.past = views[i].Jobs()
			sortByTrigger(s.past, desc)
		} else {
			s.spokes = append(s.spokes, views[i])
		}
	}
	sort.Slice(s.spokes, func(i, j int) bool {
		if desc {
			return s.spokes[i].Start.After(s.spokes[j].Start)
		}
		return s.spokes[i].Start.Before(s.spokes[j].Start)
	})
	// The merge depends on windows not overlapping. If they ever do, fall back
	// to sorting everything rather than return rows out of order.
	for i := 1; i < len(s.spokes); i++ {
		a, b := s.spokes[i-1], s.spokes[i]
		if desc {
			a, b = b, a
		}
		if b.Start.Before(a.End) {
			return newSortedSource(views, colTriggerAt, desc)
		}
	}
	return s
}

func (s *triggerSource) next() (chronomq.JobView, *chronomq.SpokeView, bool) {
	for s.ci >= len(s.cur) && s.si < len(s.spokes) {
		s.cur = s.spokes[s.si].Jobs()
		sortByTrigger(s.cur, s.desc)
		s.ci = 0
		s.si++
	}
	havePast, haveCur := s.pi < len(s.past), s.ci < len(s.cur)
	switch {
	case havePast && (!haveCur || s.before(&s.past[s.pi], &s.cur[s.ci])):
		s.pi++
		return s.past[s.pi-1], s.pastSpoke, true
	case haveCur:
		s.ci++
		return s.cur[s.ci-1], &s.spokes[s.si-1], true
	}
	return chronomq.JobView{}, nil, false
}

func (s *triggerSource) before(a, b *chronomq.JobView) bool {
	if s.desc {
		return triggerLess(b, a)
	}
	return triggerLess(a, b)
}

func sortByTrigger(jobs []chronomq.JobView, desc bool) {
	sort.Slice(jobs, func(i, j int) bool {
		if desc {
			return triggerLess(&jobs[j], &jobs[i])
		}
		return triggerLess(&jobs[i], &jobs[j])
	})
}

// triggerLess orders by trigger time, then id so ties are deterministic.
func triggerLess(a, b *chronomq.JobView) bool {
	if !a.TriggerAt.Equal(b.TriggerAt) {
		return a.TriggerAt.Before(b.TriggerAt)
	}
	return a.ID < b.ID
}
