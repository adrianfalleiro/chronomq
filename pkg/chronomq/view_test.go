package chronomq_test

import (
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"

	. "github.com/chronomq/chronomq/pkg/chronomq"
)

var _ = Describe("Hub read views", func() {
	var h *Hub
	now := time.Now()

	BeforeEach(func() {
		h = NewHub(&HubOpts{SpokeSpan: 10 * time.Second})
		Expect(h.AddJobLocked(NewJob("past", now.Add(-time.Minute), []byte("p")))).To(Succeed())
		Expect(h.AddJobLocked(NewJob("soon", now.Add(time.Minute), []byte("s")))).To(Succeed())
		Expect(h.AddJobLocked(NewJob("later", now.Add(time.Hour), []byte("l")))).To(Succeed())
	})

	It("lists the past spoke first and every scheduled spoke", func() {
		views := h.SpokeViews()
		Expect(views).To(HaveLen(3))
		Expect(views[0].Kind).To(Equal(SpokeKindPast))
		Expect(views[0].JobCount).To(Equal(1))

		total := 0
		for _, v := range views {
			Expect(v.Jobs()).To(HaveLen(v.JobCount))
			total += v.JobCount
		}
		Expect(total).To(Equal(3))
	})

	It("copies job fields without removing jobs", func() {
		var ids []string
		for _, v := range h.SpokeViews() {
			for _, j := range v.Jobs() {
				ids = append(ids, j.ID)
			}
		}
		Expect(ids).To(ConsistOf("past", "soon", "later"))
		Expect(h.Stats().CurrentJobs).To(Equal(int64(3)))
	})

	It("finds a job by id and reports its spoke", func() {
		j, s, ok := h.FindJob("soon")
		Expect(ok).To(BeTrue())
		Expect(j.Body).To(Equal([]byte("s")))
		Expect(s.Kind).To(Equal(SpokeKindScheduled))
		Expect(s.Start).To(BeTemporally("<=", j.TriggerAt))
		Expect(s.End).To(BeTemporally(">", j.TriggerAt))

		_, s, ok = h.FindJob("past")
		Expect(ok).To(BeTrue())
		Expect(s.Kind).To(Equal(SpokeKindPast))

		_, _, ok = h.FindJob("missing")
		Expect(ok).To(BeFalse())
	})

	It("stops finding jobs once they are dequeued or cancelled", func() {
		Expect(h.NextLocked().ID()).To(Equal("past"))
		_, _, ok := h.FindJob("past")
		Expect(ok).To(BeFalse())

		_, err := h.CancelJobLocked("later")
		Expect(err).To(BeNil())
		_, _, ok = h.FindJob("later")
		Expect(ok).To(BeFalse())
	})

	It("reads safely while jobs are added, dequeued and cancelled", func() {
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
				id := fmt.Sprintf("w-%d", i)
				_ = h.AddJobLocked(NewJob(id, time.Now().Add(time.Duration(i%50-10)*time.Millisecond), nil))
				h.NextLocked()
				if i%3 == 0 {
					_, _ = h.CancelJobLocked(id)
				}
			}
		}()
		for i := 0; i < 200; i++ {
			for _, v := range h.SpokeViews() {
				v.Jobs()
			}
			h.FindJob(fmt.Sprintf("w-%d", i))
		}
		close(stop)
		wg.Wait()
	})
})
