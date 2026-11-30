package chronomq

import "time"

// SpokeKind classifies where a spoke sits in the hub.
type SpokeKind string

const (
	// SpokeKindPast is the hub's catch-all spoke for jobs whose trigger time had passed when added.
	SpokeKindPast SpokeKind = "past"
	// SpokeKindCurrent is the spoke the hub is currently dequeuing from.
	SpokeKindCurrent SpokeKind = "current"
	// SpokeKindScheduled is any other spoke waiting its turn.
	SpokeKindScheduled SpokeKind = "scheduled"
)

// SpokeView is a read-only, point-in-time description of a spoke.
// It keeps a reference to the spoke so its jobs can be read later without the hub lock.
type SpokeView struct {
	ID         string
	Start, End time.Time
	Kind       SpokeKind
	JobCount   int

	spoke *Spoke
}

// JobView is a read-only copy of a job's fields. Body shares the job's backing
// array: job bodies are never mutated after creation, so callers must not modify it.
type JobView struct {
	ID        string
	TriggerAt time.Time
	Body      []byte
	Pri       int32
	TTR       time.Duration
}

func viewOf(j *Job) JobView {
	return JobView{ID: j.id, TriggerAt: j.triggerAt, Body: j.body, Pri: j.pri, TTR: j.ttr}
}

// spokeView builds a view of s. The caller must hold the hub lock.
func (h *Hub) spokeView(s *Spoke) SpokeView {
	k := SpokeKindScheduled
	switch s {
	case h.pastSpoke:
		k = SpokeKindPast
	case h.currentSpoke:
		k = SpokeKindCurrent
	}
	s.Lock()
	n := s.PendingJobsLen()
	s.Unlock()
	return SpokeView{ID: s.ID().String(), Start: s.Start(), End: s.End(), Kind: k, JobCount: n, spoke: s}
}

// SpokeViews lists every spoke, past spoke first. The hub lock is held only while
// the list is built; read each spoke's jobs afterwards with SpokeView.Jobs.
//
// Views are best effort: jobs may be added or dequeued after the list is taken.
func (h *Hub) SpokeViews() []SpokeView {
	h.lock.Lock()
	defer h.lock.Unlock()

	out := make([]SpokeView, 0, len(h.spokeMap)+1)
	out = append(out, h.spokeView(h.pastSpoke))
	for _, s := range h.spokeMap {
		out = append(out, h.spokeView(s))
	}
	return out
}

// Jobs copies the spoke's pending jobs, in no particular order, holding only the spoke lock.
func (v SpokeView) Jobs() []JobView {
	s := v.spoke
	s.Lock()
	defer s.Unlock()

	out := make([]JobView, s.jobQueue.Len())
	for i := range out {
		out[i] = viewOf(s.jobQueue.AtIdx(i).Value().(*Job))
	}
	return out
}

// FindJob looks up a pending job by id without removing it.
// It costs one map lookup per spoke, like CancelJobLocked.
func (h *Hub) FindJob(id string) (JobView, SpokeView, bool) {
	h.lock.Lock()
	defer h.lock.Unlock()

	if !h.jobFilter.Lookup([]byte(id)) {
		return JobView{}, SpokeView{}, false
	}

	find := func(s *Spoke) (JobView, bool) {
		s.Lock()
		defer s.Unlock()
		if item, ok := s.jobMap[id]; ok {
			return viewOf(item.Value().(*Job)), true
		}
		return JobView{}, false
	}

	if j, ok := find(h.pastSpoke); ok {
		return j, h.spokeView(h.pastSpoke), true
	}
	for _, s := range h.spokeMap {
		if j, ok := find(s); ok {
			return j, h.spokeView(s), true
		}
	}
	return JobView{}, SpokeView{}, false
}
