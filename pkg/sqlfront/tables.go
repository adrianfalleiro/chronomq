package sqlfront

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"

	"github.com/chronomq/chronomq/pkg/chronomq"
)

const (
	// DatabaseName is the only database the frontend serves.
	DatabaseName = "chronomq"

	jobsTableName   = "jobs"
	spokesTableName = "spokes"
	statsTableName  = "hub_stats"

	// how often row iterators check for cancellation and the query deadline
	checkEvery = 1024
)

var datetime6 = types.MustCreateDatetimeType(query.Type_DATETIME, 6)

// ---- database ----

type provider struct{ db *database }

var _ sql.DatabaseProvider = (*provider)(nil)

func (p *provider) Database(_ *sql.Context, name string) (sql.Database, error) {
	if strings.EqualFold(name, DatabaseName) {
		return p.db, nil
	}
	return nil, sql.ErrDatabaseNotFound.New(name)
}

func (p *provider) HasDatabase(_ *sql.Context, name string) bool {
	return strings.EqualFold(name, DatabaseName)
}

func (p *provider) AllDatabases(*sql.Context) []sql.Database { return []sql.Database{p.db} }

type database struct{ tables map[string]sql.Table }

var _ sql.Database = (*database)(nil)

func newDatabase(hub *chronomq.Hub, queryTimeout time.Duration) *database {
	return &database{tables: map[string]sql.Table{
		jobsTableName:   &jobsTable{hub: hub, timeout: queryTimeout},
		spokesTableName: &spokesTable{hub: hub},
		statsTableName:  &statsTable{hub: hub},
	}}
}

func (d *database) Name() string { return DatabaseName }

func (d *database) GetTableInsensitive(_ *sql.Context, name string) (sql.Table, bool, error) {
	t, ok := d.tables[strings.ToLower(name)]
	return t, ok, nil
}

func (d *database) GetTableNames(*sql.Context) ([]string, error) {
	return []string{statsTableName, jobsTableName, spokesTableName}, nil
}

// The database has no views, but must implement sql.ViewDatabase: once auth is
// enabled, GMS wraps it in a PrivilegedDatabase whose view lookup fails every
// table reference on databases that don't implement it.
var _ sql.ViewDatabase = (*database)(nil)

func (d *database) CreateView(*sql.Context, string, string, string) error {
	return sql.ErrReadOnly.New()
}
func (d *database) DropView(*sql.Context, string) error                 { return sql.ErrReadOnly.New() }
func (d *database) AllViews(*sql.Context) ([]sql.ViewDefinition, error) { return nil, nil }
func (d *database) GetViewDefinition(*sql.Context, string) (sql.ViewDefinition, bool, error) {
	return sql.ViewDefinition{}, false, nil
}

// ---- jobs ----

const (
	colID = iota
	colTriggerAt
	colBody
	colBodySize
	colPriority
	colTTRMillis
	colSpokeID
	colSpokeKind
)

var jobsSchema = sql.Schema{
	{Name: "id", Type: types.MustCreateString(sqltypes.VarChar, 16383, sql.Collation_Default), Source: jobsTableName, PrimaryKey: true},
	{Name: "trigger_at", Type: datetime6, Source: jobsTableName, Comment: "UTC"},
	{Name: "body", Type: types.LongBlob, Source: jobsTableName},
	{Name: "body_size", Type: types.Int64, Source: jobsTableName},
	{Name: "priority", Type: types.Int32, Source: jobsTableName},
	{Name: "ttr_ms", Type: types.Int64, Source: jobsTableName},
	{Name: "spoke_id", Type: types.Text, Source: jobsTableName},
	{Name: "spoke_kind", Type: types.Text, Source: jobsTableName},
}

// jobsTable exposes every pending job, one partition per spoke.
// It supports column projection, an id index and spoke pruning on trigger_at.
type jobsTable struct {
	hub     *chronomq.Hub
	timeout time.Duration
	cols    []int // projected column indexes into jobsSchema; nil means all
}

var (
	_ sql.Table            = (*jobsTable)(nil)
	_ sql.ProjectedTable   = (*jobsTable)(nil)
	_ sql.IndexAddressable = (*jobsTable)(nil)
	_ sql.IndexedTable     = (*jobsTable)(nil)
	_ sql.StatisticsTable  = (*jobsTable)(nil)
	_ sql.PrimaryKeyTable  = (*jobsTable)(nil)
)

func (t *jobsTable) Name() string               { return jobsTableName }
func (t *jobsTable) String() string             { return jobsTableName }
func (t *jobsTable) Collation() sql.CollationID { return sql.Collation_Default }

func (t *jobsTable) Schema() sql.Schema {
	if t.cols == nil {
		return jobsSchema
	}
	s := make(sql.Schema, len(t.cols))
	for i, c := range t.cols {
		s[i] = jobsSchema[c]
	}
	return s
}

func (t *jobsTable) PrimaryKeySchema() sql.PrimaryKeySchema {
	return sql.NewPrimaryKeySchema(jobsSchema)
}

func (t *jobsTable) WithProjections(colNames []string) sql.Table {
	cols := make([]int, len(colNames))
	for i, n := range colNames {
		cols[i] = jobsSchema.IndexOfColName(n)
	}
	nt := *t
	nt.cols = cols
	return &nt
}

func (t *jobsTable) Projections() []string {
	if t.cols == nil {
		return nil
	}
	names := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = jobsSchema[c].Name
	}
	return names
}

func (t *jobsTable) RowCount(*sql.Context) (uint64, bool, error) {
	n := t.hub.Stats().CurrentJobs
	if n < 0 {
		n = 0
	}
	return uint64(n), false, nil
}

func (t *jobsTable) DataLength(*sql.Context) (uint64, error) { return 0, nil }

// spokePartition scans one spoke.
type spokePartition struct{ v chronomq.SpokeView }

func (p spokePartition) Key() []byte { return []byte(p.v.ID) }

// sortedPartition is the single partition returned for an index lookup. Its rows
// come back sorted by the index column: GMS v0.20.0 drops the Sort above an
// IndexedTableAccess even when the index reports IndexOrderNone.
type sortedPartition struct {
	col     int
	reverse bool
	ids     []string             // point lookups on id; nil otherwise
	views   []chronomq.SpokeView // spokes to scan when ids is nil
}

func (p sortedPartition) Key() []byte { return []byte("lookup") }

func spokePartitions(views []chronomq.SpokeView) sql.PartitionIter {
	parts := make([]sql.Partition, len(views))
	for i, v := range views {
		parts[i] = spokePartition{v}
	}
	return sql.PartitionsToPartitionIter(parts...)
}

func (t *jobsTable) Partitions(*sql.Context) (sql.PartitionIter, error) {
	return spokePartitions(t.hub.SpokeViews()), nil
}

func (t *jobsTable) PartitionRows(ctx *sql.Context, p sql.Partition) (sql.RowIter, error) {
	it := &jobIter{cols: t.cols, deadline: deadline(ctx, t.timeout)}
	switch p := p.(type) {
	case spokePartition:
		it.spoke = p.v
		it.jobs = p.v.Jobs()
	case sortedPartition:
		it.perJobSpoke = true
		if p.ids != nil {
			for _, id := range p.ids {
				if j, s, ok := t.hub.FindJob(id); ok {
					it.jobs = append(it.jobs, j)
					it.spokes = append(it.spokes, s)
				}
			}
		} else {
			for _, v := range p.views {
				for _, j := range v.Jobs() {
					it.jobs = append(it.jobs, j)
					it.spokes = append(it.spokes, v)
				}
			}
		}
		sort.Stable(byColumn{it: it, col: p.col, reverse: p.reverse})
	default:
		return nil, fmt.Errorf("sqlfront: unexpected partition %T", p)
	}
	return it, nil
}

// ---- jobs indexes ----

func (t *jobsTable) GetIndexes(*sql.Context) ([]sql.Index, error) {
	return []sql.Index{
		&jobsIndex{id: "PRIMARY", col: colID, unique: true},
		&jobsIndex{id: "trigger_at", col: colTriggerAt},
	}, nil
}

func (t *jobsTable) IndexedAccess(_ *sql.Context, lookup sql.IndexLookup) sql.IndexedTable {
	if _, ok := lookup.Index.(*jobsIndex); !ok {
		return nil
	}
	return t
}

// PreciseMatch is false: lookups may return extra rows and the engine re-applies the filter.
func (t *jobsTable) PreciseMatch() bool { return false }

func (t *jobsTable) LookupPartitions(ctx *sql.Context, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	idx, _ := lookup.Index.(*jobsIndex)
	ranges, ok := lookup.Ranges.(sql.MySQLRangeCollection)
	if idx == nil || !ok {
		return t.Partitions(ctx)
	}
	if lookup.IsEmptyRange {
		return sql.PartitionsToPartitionIter(), nil
	}

	p := sortedPartition{col: idx.col, reverse: lookup.IsReverse}
	if ids, ok := pointKeys(ranges); ok && idx.col == colID {
		p.ids = ids
		return sql.PartitionsToPartitionIter(p), nil
	}
	for _, v := range t.hub.SpokeViews() {
		if idx.col != colTriggerAt || spokeOverlaps(v, ranges) {
			p.views = append(p.views, v)
		}
	}
	return sql.PartitionsToPartitionIter(p), nil
}

// byColumn sorts a jobIter's jobs (and their spokes) by an index column.
type byColumn struct {
	it      *jobIter
	col     int
	reverse bool
}

func (b byColumn) Len() int { return len(b.it.jobs) }

func (b byColumn) Swap(i, j int) {
	b.it.jobs[i], b.it.jobs[j] = b.it.jobs[j], b.it.jobs[i]
	b.it.spokes[i], b.it.spokes[j] = b.it.spokes[j], b.it.spokes[i]
}

func (b byColumn) Less(i, j int) bool {
	if b.reverse {
		i, j = j, i
	}
	ji, jj := b.it.jobs[i], b.it.jobs[j]
	if b.col == colTriggerAt && !ji.TriggerAt.Equal(jj.TriggerAt) {
		return ji.TriggerAt.Before(jj.TriggerAt)
	}
	// id order matches the column's binary collation
	return ji.ID < jj.ID
}

// pointKeys returns the string keys if every range is an exact single-value match.
func pointKeys(ranges sql.MySQLRangeCollection) ([]string, bool) {
	keys := make([]string, 0, len(ranges))
	for _, r := range ranges {
		if len(r) != 1 {
			return nil, false
		}
		lo, okLo := r[0].LowerBound.(sql.Below)
		hi, okHi := r[0].UpperBound.(sql.Above)
		if !okLo || !okHi {
			return nil, false
		}
		ls, okL := lo.Key.(string)
		hs, okH := hi.Key.(string)
		if !okL || !okH || ls != hs {
			return nil, false
		}
		keys = append(keys, ls)
	}
	return keys, true
}

// spokeOverlaps reports whether any range could match a job in v.
// It errs toward true: the engine re-applies the filter to every row.
func spokeOverlaps(v chronomq.SpokeView, ranges sql.MySQLRangeCollection) bool {
	for _, r := range ranges {
		if len(r) != 1 {
			return true
		}
		ce := r[0]
		if ce.HasLowerBound() {
			if lo, ok := sql.GetMySQLRangeCutKey(ce.LowerBound).(time.Time); ok && !v.End.After(lo) {
				continue // spoke ends (exclusive) at or before the range starts
			}
		}
		if ce.HasUpperBound() {
			if hi, ok := sql.GetMySQLRangeCutKey(ce.UpperBound).(time.Time); ok && v.Start.After(hi) {
				continue // spoke starts after the range ends
			}
		}
		return true
	}
	return false
}

type jobsIndex struct {
	id     string
	col    int
	unique bool
}

var _ sql.OrderedIndex = (*jobsIndex)(nil)

func (i *jobsIndex) ID() string              { return i.id }
func (i *jobsIndex) Database() string        { return DatabaseName }
func (i *jobsIndex) Table() string           { return jobsTableName }
func (i *jobsIndex) IsUnique() bool          { return i.unique }
func (i *jobsIndex) IsSpatial() bool         { return false }
func (i *jobsIndex) IsFullText() bool        { return false }
func (i *jobsIndex) IsVector() bool          { return false }
func (i *jobsIndex) Comment() string         { return "" }
func (i *jobsIndex) IndexType() string       { return "BTREE" }
func (i *jobsIndex) IsGenerated() bool       { return false }
func (i *jobsIndex) PrefixLengths() []uint16 { return nil }

func (i *jobsIndex) CanSupport(*sql.Context, ...sql.Range) bool { return true }

// Order reports that lookups return rows unsorted. Without this, GMS assumes
// index order and drops the Sort for ORDER BY on the indexed column.
func (i *jobsIndex) Order() sql.IndexOrder                 { return sql.IndexOrderNone }
func (i *jobsIndex) Reversible() bool                      { return false }
func (i *jobsIndex) CanSupportOrderBy(sql.Expression) bool { return false }

func (i *jobsIndex) expr() string {
	c := jobsSchema[i.col]
	return expression.NewGetFieldWithTable(i.col, 0, c.Type, DatabaseName, jobsTableName, c.Name, c.Nullable).String()
}

func (i *jobsIndex) Expressions() []string { return []string{i.expr()} }

func (i *jobsIndex) ColumnExpressionTypes() []sql.ColumnExpressionType {
	return []sql.ColumnExpressionType{{Expression: i.expr(), Type: jobsSchema[i.col].Type}}
}

// ---- jobs rows ----

type jobIter struct {
	cols     []int
	deadline time.Time

	jobs        []chronomq.JobView
	spoke       chronomq.SpokeView   // set when scanning a single spoke
	spokes      []chronomq.SpokeView // set per job for index lookups
	perJobSpoke bool
	i           int
}

func (it *jobIter) Next(ctx *sql.Context) (sql.Row, error) {
	if it.i >= len(it.jobs) {
		return nil, io.EOF
	}
	if it.i%checkEvery == 0 {
		if err := checkQuery(ctx, it.deadline); err != nil {
			return nil, err
		}
	}
	j, s := it.jobs[it.i], it.spoke
	if it.perJobSpoke {
		s = it.spokes[it.i]
	}
	it.i++

	if it.cols == nil {
		row := make(sql.Row, len(jobsSchema))
		for c := range jobsSchema {
			row[c] = jobValue(c, j, s)
		}
		return row, nil
	}
	row := make(sql.Row, len(it.cols))
	for i, c := range it.cols {
		row[i] = jobValue(c, j, s)
	}
	return row, nil
}

func (it *jobIter) Close(*sql.Context) error { return nil }

func jobValue(col int, j chronomq.JobView, s chronomq.SpokeView) interface{} {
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

// ---- spokes ----

var spokesSchema = sql.Schema{
	{Name: "spoke_id", Type: types.Text, Source: spokesTableName, PrimaryKey: true},
	{Name: "kind", Type: types.Text, Source: spokesTableName},
	{Name: "start_at", Type: datetime6, Source: spokesTableName, Comment: "UTC, inclusive"},
	{Name: "end_at", Type: datetime6, Source: spokesTableName, Comment: "UTC, exclusive"},
	{Name: "job_count", Type: types.Int64, Source: spokesTableName},
}

type spokesTable struct{ hub *chronomq.Hub }

var _ sql.Table = (*spokesTable)(nil)

func (t *spokesTable) Name() string               { return spokesTableName }
func (t *spokesTable) String() string             { return spokesTableName }
func (t *spokesTable) Schema() sql.Schema         { return spokesSchema }
func (t *spokesTable) Collation() sql.CollationID { return sql.Collation_Default }

func (t *spokesTable) Partitions(*sql.Context) (sql.PartitionIter, error) {
	return sql.PartitionsToPartitionIter(singlePartition{}), nil
}

func (t *spokesTable) PartitionRows(*sql.Context, sql.Partition) (sql.RowIter, error) {
	views := t.hub.SpokeViews()
	rows := make([]sql.Row, len(views))
	for i, v := range views {
		rows[i] = sql.NewRow(v.ID, string(v.Kind), v.Start.UTC(), v.End.UTC(), int64(v.JobCount))
	}
	return sql.RowsToRowIter(rows...), nil
}

// ---- hub_stats ----

var statsSchema = sql.Schema{
	{Name: "current_jobs", Type: types.Int64, Source: statsTableName},
	{Name: "removed_jobs", Type: types.Int64, Source: statsTableName},
	{Name: "current_spokes", Type: types.Int64, Source: statsTableName},
}

type statsTable struct{ hub *chronomq.Hub }

var _ sql.Table = (*statsTable)(nil)

func (t *statsTable) Name() string               { return statsTableName }
func (t *statsTable) String() string             { return statsTableName }
func (t *statsTable) Schema() sql.Schema         { return statsSchema }
func (t *statsTable) Collation() sql.CollationID { return sql.Collation_Default }

func (t *statsTable) Partitions(*sql.Context) (sql.PartitionIter, error) {
	return sql.PartitionsToPartitionIter(singlePartition{}), nil
}

func (t *statsTable) PartitionRows(*sql.Context, sql.Partition) (sql.RowIter, error) {
	s := t.hub.Stats()
	return sql.RowsToRowIter(sql.NewRow(s.CurrentJobs, s.RemovedJobs, s.CurrentSpokes)), nil
}

type singlePartition struct{}

func (singlePartition) Key() []byte { return []byte("all") }

// ---- query limits ----

func deadline(ctx *sql.Context, timeout time.Duration) time.Time {
	if timeout <= 0 {
		return time.Time{}
	}
	return ctx.QueryTime().Add(timeout)
}

func checkQuery(ctx *sql.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !deadline.IsZero() && time.Now().After(deadline) {
		return ErrQueryTimeout
	}
	return nil
}
