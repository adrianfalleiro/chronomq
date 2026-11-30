package sqlfront

import (
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	. "github.com/onsi/ginkgo"
	. "github.com/onsi/ginkgo/extensions/table"
	. "github.com/onsi/gomega"

	"github.com/chronomq/chronomq/pkg/chronomq"
)

var _ = Describe("range helpers", func() {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	spoke := chronomq.SpokeView{Start: t0, End: t0.Add(10 * time.Second)} // [t0, t0+10s)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	rng := func(lo, hi sql.MySQLRangeCut) sql.MySQLRangeCollection {
		return sql.MySQLRangeCollection{{{LowerBound: lo, UpperBound: hi, Typ: datetime6}}}
	}

	DescribeTable("spokeOverlaps keeps every spoke that could hold a match",
		func(r sql.MySQLRangeCollection, want bool) {
			Expect(spokeOverlaps(spoke, r)).To(Equal(want))
		},
		Entry("inside", rng(sql.Below{Key: at(2)}, sql.Above{Key: at(3)}), true),
		Entry("covers", rng(sql.Below{Key: at(-5)}, sql.Above{Key: at(50)}), true),
		Entry(">= start", rng(sql.Below{Key: at(0)}, sql.AboveAll{}), true),
		Entry(">= end: end is exclusive", rng(sql.Below{Key: at(10)}, sql.AboveAll{}), false),
		Entry("> just before end", rng(sql.Above{Key: at(9)}, sql.AboveAll{}), true),
		Entry("<= start", rng(sql.BelowNull{}, sql.Above{Key: at(0)}), true),
		Entry("< start: kept, the engine re-filters", rng(sql.BelowNull{}, sql.Below{Key: at(0)}), true),
		Entry("before start", rng(sql.BelowNull{}, sql.Above{Key: at(-1)}), false),
		Entry("after end", rng(sql.Below{Key: at(11)}, sql.AboveAll{}), false),
		Entry("unbounded", rng(sql.BelowNull{}, sql.AboveAll{}), true),
		Entry("non-time key: kept", rng(sql.Below{Key: "x"}, sql.AboveAll{}), true),
		Entry("one of two ranges hits", append(rng(sql.Below{Key: at(-9)}, sql.Above{Key: at(-8)}), rng(sql.Below{Key: at(5)}, sql.Above{Key: at(5)})...), true),
		Entry("neither of two ranges hits", append(rng(sql.Below{Key: at(-9)}, sql.Above{Key: at(-8)}), rng(sql.Below{Key: at(20)}, sql.Above{Key: at(21)})...), false),
	)

	It("pointKeys accepts only exact single-value ranges", func() {
		point := func(k string) sql.MySQLRange {
			return sql.MySQLRange{{LowerBound: sql.Below{Key: k}, UpperBound: sql.Above{Key: k}}}
		}
		keys, ok := pointKeys(sql.MySQLRangeCollection{point("a"), point("b")})
		Expect(ok).To(BeTrue())
		Expect(keys).To(Equal([]string{"a", "b"}))

		_, ok = pointKeys(sql.MySQLRangeCollection{{{LowerBound: sql.Below{Key: "a"}, UpperBound: sql.Above{Key: "b"}}}})
		Expect(ok).To(BeFalse())
		_, ok = pointKeys(sql.MySQLRangeCollection{{{LowerBound: sql.Above{Key: "a"}, UpperBound: sql.AboveAll{}}}})
		Expect(ok).To(BeFalse())
	})
})
