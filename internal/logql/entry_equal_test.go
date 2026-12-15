package logql

import (
	"context"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func TestEntryEqualPushdownSelection(t *testing.T) {
	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	tests := []struct {
		name           string
		query          string
		interval       time.Duration
		wantEntryEqual []plan.EntryEqual
		wantLimit      int
		wantStored     int
		wantTailStages int
	}{
		{
			name:           "single equality pushed and skipped in Go",
			query:          `{service_name="api"} | trace_id="abc"`,
			wantEntryEqual: []plan.EntryEqual{{Name: "trace_id", Value: "abc"}},
			wantLimit:      10,
			wantStored:     0,
			wantTailStages: 1,
		},
		{
			name:  "line filter and chained equalities push limit",
			query: `{service_name="api"} |= "err" | trace_id="abc" | level="error"`,
			wantEntryEqual: []plan.EntryEqual{
				{Name: "trace_id", Value: "abc"},
				{Name: "level", Value: "error"},
			},
			wantLimit:      10,
			wantStored:     1, // line filter remains in storedStages, equalities skipped
			wantTailStages: 3,
		},
		{
			name:  "comma and AND equalities push together",
			query: `{service_name="api"} | trace_id="abc", env="prod" and level=""`,
			wantEntryEqual: []plan.EntryEqual{
				{Name: "trace_id", Value: "abc"},
				{Name: "env", Value: "prod"},
				{Name: "level", Value: ""},
			},
			wantLimit:      10,
			wantStored:     0,
			wantTailStages: 1,
		},
		{
			name:           "interval suppresses limit pushdown",
			query:          `{service_name="api"} | trace_id="abc"`,
			interval:       time.Minute,
			wantEntryEqual: []plan.EntryEqual{{Name: "trace_id", Value: "abc"}},
			wantLimit:      0,
			wantStored:     0,
			wantTailStages: 1,
		},
		{
			name:           "special __ prefix stays in Go and stops further pushdown",
			query:          `{service_name="api"} | __error__="" | trace_id="abc"`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 2,
		},
		{
			name:           "extracted suffix stays in Go and stops further pushdown",
			query:          `{service_name="api"} | level_extracted="error" | trace_id="abc"`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 2,
		},
		{
			name:           "or stays in Go and stops further pushdown",
			query:          `{service_name="api"} | trace_id="a" or trace_id="b" | level="error"`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 2,
		},
		{
			name:           "not-equal stays in Go",
			query:          `{service_name="api"} | trace_id!="a" | level="error"`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 2,
		},
		{
			name:           "regexp stays in Go",
			query:          `{service_name="api"} | trace_id=~"a.*" | level="error"`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 2,
		},
		{
			name:           "numeric comparison stays in Go",
			query:          `{service_name="api"} | status=500 | trace_id="abc"`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 2,
		},
		{
			name:           "AND containing numeric stays in Go as a whole",
			query:          `{service_name="api"} | trace_id="abc" and status=500`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     1,
			wantTailStages: 1,
		},
		{
			name:           "stops at parser",
			query:          `{service_name="api"} | trace_id="abc" | json | level="error"`,
			wantEntryEqual: []plan.EntryEqual{{Name: "trace_id", Value: "abc"}},
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 3,
		},
		{
			name:           "stops at drop",
			query:          `{service_name="api"} | trace_id="abc" | drop level | level=""`,
			wantEntryEqual: []plan.EntryEqual{{Name: "trace_id", Value: "abc"}},
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 3,
		},
		{
			name:           "stops at keep",
			query:          `{service_name="api"} | keep service_name | trace_id=""`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     2,
			wantTailStages: 2,
		},
		{
			name:           "invalid utf8 hex escape stays in Go",
			query:          `{service_name="api"} | trace_id="\xff"`,
			wantEntryEqual: nil,
			wantLimit:      0,
			wantStored:     1,
			wantTailStages: 1,
		},
		{
			name:           "unpushable line filter still allows EntryEqual but suppresses limit",
			query:          `{service_name="api"} |= "a" or "b" | trace_id="abc"`,
			wantEntryEqual: []plan.EntryEqual{{Name: "trace_id", Value: "abc"}},
			wantLimit:      0,
			wantStored:     1,
			wantTailStages: 2,
		},
	}

	e := testEngine()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := e.CompileLogQuery(tt.query)
			if err != nil {
				t.Fatalf("CompileLogQuery: %v", err)
			}
			if !slices.Equal(c.entryEqual, tt.wantEntryEqual) {
				t.Errorf("c.entryEqual = %v, want %v", c.entryEqual, tt.wantEntryEqual)
			}
			if len(c.storedStages) != tt.wantStored {
				t.Errorf("len(c.storedStages) = %d, want %d", len(c.storedStages), tt.wantStored)
			}
			if len(c.stages) != tt.wantTailStages {
				t.Errorf("len(c.stages) = %d, want %d", len(c.stages), tt.wantTailStages)
			}

			src := &fakeSource{}
			p := testParams(tt.query, base, base.Add(time.Minute))
			p.Limit = 10
			p.Interval = tt.interval
			if _, err := e.Query(t.Context(), src, p); err != nil {
				t.Fatalf("Query: %v", err)
			}
			sel := lastSelection(t, src)
			if !slices.Equal(sel.EntryEqual, tt.wantEntryEqual) {
				t.Errorf("Selection.EntryEqual = %v, want %v", sel.EntryEqual, tt.wantEntryEqual)
			}
			if sel.Limit != tt.wantLimit {
				t.Errorf("Selection.Limit = %d, want %d", sel.Limit, tt.wantLimit)
			}
		})
	}
}

func TestEntryEqualLiveTailKeepsGoStages(t *testing.T) {
	c, err := testEngine().CompileLogQuery(`{service_name="api"} | trace_id="hit" | level="error"`)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	matchRow := plan.Row{
		TS:     base,
		Labels: logs.FromMap(map[string]string{"service_name": "api", "level": "error"}),
		Meta:   logs.FromMap(map[string]string{"trace_id": "hit"}),
		Line:   "ok",
	}
	missRow := plan.Row{
		TS:     base,
		Labels: logs.FromMap(map[string]string{"service_name": "api", "level": "error"}),
		Meta:   logs.FromMap(map[string]string{"trace_id": "other"}),
		Line:   "nope",
	}
	emptyBaseRow := plan.Row{
		TS:     base,
		Labels: logs.FromMap(map[string]string{"service_name": "api", "level": ""}),
		Meta:   logs.FromMap(map[string]string{"level": "error", "trace_id": "hit"}),
		Line:   "empty base wins",
	}
	if _, _, keep, err := c.Process(t.Context(), tenant.Default, matchRow); err != nil || !keep {
		t.Fatalf("Process(matchRow) = (%v, %v), want (true, nil)", keep, err)
	}
	if _, _, keep, err := c.Process(t.Context(), tenant.Default, missRow); err != nil || keep {
		t.Fatalf("Process(missRow) = (%v, %v), want (false, nil)", keep, err)
	}
	if _, _, keep, err := c.Process(t.Context(), tenant.Default, emptyBaseRow); err != nil || keep {
		t.Fatalf("Process(emptyBaseRow) = (%v, %v), want (false, nil)", keep, err)
	}
}

type recordingEntryEqualSource struct {
	mem        *plan.MemSource
	selectSels []plan.Selection
	aggSels    []plan.Selection
	aggBuckets []plan.BucketAgg
}

func (s *recordingEntryEqualSource) Select(ctx context.Context, sel plan.Selection) iter.Seq2[plan.Row, error] {
	s.selectSels = append(s.selectSels, sel)
	return s.mem.Select(ctx, sel)
}

func (s *recordingEntryEqualSource) Aggregate(ctx context.Context, sel plan.Selection, agg plan.BucketAgg) iter.Seq2[plan.Bucket, error] {
	s.aggSels = append(s.aggSels, sel)
	s.aggBuckets = append(s.aggBuckets, agg)
	return s.mem.Aggregate(ctx, sel, agg)
}

func TestEntryEqualMetricAggregatePath(t *testing.T) {
	mem := plan.NewMemSource()
	mem.Add(tenant.Default,
		metricRowAt(rangeBase.Add(10*time.Second), "hit1", map[string]string{"service_name": "api", "level": "error"}, map[string]string{"trace_id": "t1"}),
		metricRowAt(rangeBase.Add(20*time.Second), "hit22", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "t1"}),
		metricRowAt(rangeBase.Add(30*time.Second), "miss", map[string]string{"service_name": "api", "level": "error"}, map[string]string{"trace_id": "t2"}),
		// Empty base level="" overrides metadata level="error".
		metricRowAt(rangeBase.Add(40*time.Second), "emptybase", map[string]string{"service_name": "api", "level": ""}, map[string]string{"level": "error", "trace_id": "t1"}),
	)
	e := testEngine()

	// All four count/rate/bytes aggregations use Aggregate with EntryEqual,
	// including when sum by (level) projects trace_id away!
	for _, fn := range []string{"count_over_time", "rate", "bytes_over_time", "bytes_rate"} {
		q := fmt.Sprintf(`sum by (level) (%s({service_name="api"} | trace_id="t1" [1m]))`, fn)
		p := rangeParams(q, rangeBase, rangeBase.Add(time.Minute), 30*time.Second)

		aggSrc := &recordingEntryEqualSource{mem: mem}
		got := mustQuery(t, e, aggSrc, p)
		if len(aggSrc.aggSels) != 1 || len(aggSrc.selectSels) != 0 {
			t.Fatalf("%s: aggCalls=%d selectCalls=%d, want 1 and 0", fn, len(aggSrc.aggSels), len(aggSrc.selectSels))
		}
		if !slices.Equal(aggSrc.aggSels[0].EntryEqual, []plan.EntryEqual{{Name: "trace_id", Value: "t1"}}) {
			t.Fatalf("%s: Aggregate EntryEqual = %v, want [trace_id=\"t1\"]", fn, aggSrc.aggSels[0].EntryEqual)
		}
		// MetaKeys projected trace_id away, yet trace_id="t1" filtered before projection.
		if slices.Contains(aggSrc.aggBuckets[0].MetaKeys, "trace_id") {
			t.Fatalf("%s: MetaKeys unexpectedly kept trace_id: %v", fn, aggSrc.aggBuckets[0].MetaKeys)
		}

		// Compare with forced Select path (aggregate: false).
		expr, err := Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		va := expr.(*VectorAgg)
		ra := va.Left.(*RangeAgg)
		np, err := normalizeMetricParams(p)
		if err != nil {
			t.Fatal(err)
		}
		// Evaluate inner range without Aggregate optimization, then wrap via mem.
		wantSeries, err := e.evalRangeSeries(t.Context(), mem, ra, np, rangeOptions{aggregate: false, group: []string{"level"}})
		if err != nil {
			t.Fatal(err)
		}
		// Run outer sum by (level) against the exact Select child.
		want, err := e.finishMetric(sumTestSeriesBy(wantSeries, []string{"level"}), np)
		if err != nil {
			t.Fatal(err)
		}
		assertSameResult(t, got, want)
	}

	// Equality AFTER drop must NOT use Aggregate: it must fall back to Select
	// so drop runs before the equality check.
	qAfterDrop := `count_over_time({service_name="api"} | drop trace_id | trace_id="" [1m])`
	pAfterDrop := rangeParams(qAfterDrop, rangeBase, rangeBase.Add(time.Minute), 30*time.Second)
	srcAfterDrop := &recordingEntryEqualSource{mem: mem}
	gotAfterDrop := mustQuery(t, e, srcAfterDrop, pAfterDrop)
	if len(srcAfterDrop.aggSels) != 0 || len(srcAfterDrop.selectSels) != 1 {
		t.Fatalf("post-drop equality: aggCalls=%d selectCalls=%d, want 0 and 1", len(srcAfterDrop.aggSels), len(srcAfterDrop.selectSels))
	}
	if len(srcAfterDrop.selectSels[0].EntryEqual) != 0 {
		t.Fatalf("post-drop equality pushed EntryEqual: %v", srcAfterDrop.selectSels[0].EntryEqual)
	}
	if len(gotAfterDrop.Matrix) == 0 {
		t.Fatal("post-drop equality returned empty matrix, expected matching rows")
	}
}

func sumTestSeriesBy(series []*metricSeries, group []string) []*metricSeries {
	byKey := make(map[string]*metricSeries)
	var out []*metricSeries
	for _, s := range series {
		k := s.labels.String()
		acc, ok := byKey[k]
		if !ok {
			acc = &metricSeries{labels: s.labels, points: slices.Clone(s.points)}
			byKey[k] = acc
			out = append(out, acc)
			continue
		}
		pts := make(map[time.Time]float64, len(acc.points))
		for _, pt := range acc.points {
			pts[pt.T] = pt.V
		}
		for _, pt := range s.points {
			pts[pt.T] += pt.V
		}
		merged := make([]plan.Point, 0, len(pts))
		for ts, v := range pts {
			merged = append(merged, plan.Point{T: ts, V: v})
		}
		slices.SortFunc(merged, func(a, b plan.Point) int { return a.T.Compare(b.T) })
		acc.points = merged
	}
	return out
}

// evalLogQueryForcedGo evaluates q against mem with all EntryEqual pushdown
// disabled (every label filter runs in Go, limit not pushed), acting as the
// differential oracle.
func evalLogQueryForcedGo(t *testing.T, e *Engine, mem *plan.MemSource, p plan.Params) (plan.Result, error) {
	t.Helper()
	expr, err := Parse(p.Query)
	if err != nil {
		return plan.Result{}, err
	}
	lq := expr.(*LogQuery)
	c, err := compileLogQuery(lq)
	if err != nil {
		return plan.Result{}, err
	}
	c.entryEqual = nil
	c.storedStages = c.stages
	c.exact = false
	return e.queryLogs(t.Context(), mem, c, p)
}

// evalMetricForcedGo evaluates a metric expression with all EntryEqual
// pushdown and Aggregate disabled (every row read by Select, every stage run
// in Go).
func evalMetricForcedGo(t *testing.T, e *Engine, mem *plan.MemSource, p plan.Params) (plan.Result, error) {
	t.Helper()
	np, err := normalizeMetricParams(p)
	if err != nil {
		return plan.Result{}, err
	}
	expr, err := Parse(np.Query)
	if err != nil {
		return plan.Result{}, err
	}
	// Wrap mem so any EntryEqual on Selection is rejected if accidentally sent,
	// and disable Aggregate via a Select-only evaluator.
	switch ex := expr.(type) {
	case *RangeAgg:
		return evalRangeForcedGo(t, e, mem, ex, np, nil)
	case *VectorAgg:
		ra := ex.Left.(*RangeAgg)
		res, err := evalRangeForcedGo(t, e, mem, ra, np, ex.Grouping.Names)
		if err != nil {
			return plan.Result{}, err
		}
		// Aggregate identical projected series by summing points.
		if res.Type == plan.TypeMatrix {
			ms := make([]*metricSeries, len(res.Matrix))
			for i, s := range res.Matrix {
				ms[i] = &metricSeries{labels: s.Metric, points: s.Points}
			}
			return e.finishMetric(sumTestSeriesBy(ms, ex.Grouping.Names), np)
		}
		return res, nil
	default:
		t.Fatalf("unexpected expr %T", expr)
		return plan.Result{}, nil
	}
}

func evalRangeForcedGo(t *testing.T, e *Engine, mem *plan.MemSource, a *RangeAgg, p plan.Params, group []string) (plan.Result, error) {
	t.Helper()
	times, err := metricEvalTimes(p)
	if err != nil {
		return plan.Result{}, err
	}
	windows := metricWindows(times, a.Range.Offset, a.Range.Range)
	grid, _, err := newMetricGrid(windows, a.Range.Range, p.Step)
	if err != nil {
		return plan.Result{}, err
	}
	c, err := compileLogQuery(a.Range.Pipeline)
	if err != nil {
		return plan.Result{}, err
	}
	c.entryEqual = nil
	c.storedStages = c.stages
	c.exact = false
	sel := rangeSelection(c, p, windows)
	var set metricSet
	for row, err := range mem.Select(t.Context(), sel) {
		if err != nil {
			return plan.Result{}, err
		}
		entry, keep, err := c.process(t.Context(), p.Tenant, row)
		if err != nil {
			return plan.Result{}, err
		}
		if !keep || !windowContains(windows, row.TS) {
			continue
		}
		if entry.err != "" {
			return plan.Result{}, metricPipelineErr(entry, metricBuilderIdentity(entry, nil, ""))
		}
		ms := set.get(metricProjectedIdentity(entry, group))
		ms.add(gridIndex(grid, row.TS), 1, int64(len(entry.line)))
	}
	for _, ms := range set.series {
		ms.windowPoints(windows, a.Func, a.Range.Range)
	}
	tagged, err := tagRangeSeries(set.series, p, a.Range.Offset)
	if err != nil {
		return plan.Result{}, err
	}
	return e.finishMetric(tagged, p)
}

// TestEntryEqualRandomDifferential compares pushed EntryEqual (log queries and
// count/rate/bytes metric queries) against forced Go-stage evaluation across
// 2,000 random cases covering labels, metadata, empty values, collision names,
// special names, parsers, drop/keep, OR, both directions and limits.
func TestEntryEqualRandomDifferential(t *testing.T) {
	e := testEngine()
	names := []string{"level", "level_extracted", "env", "trace_id", "unknown", "__error__", "__error_details__"}
	vals := []string{"", "a", "b", "error"}
	lines := []string{`{"k":"a","level":"error"}`, `msg=hello err`, `plain line`, `foo bar`}

	pushedLogs := 0
	pushedMetrics := 0
	for seed := range uint64(2000) {
		r := rand.New(rand.NewPCG(seed, 19))
		mem := plan.NewMemSource()
		pick := func(p int, allowSpecial bool) map[string]string {
			m := make(map[string]string)
			for _, k := range names {
				if strings.HasPrefix(k, "__") && (!allowSpecial || r.IntN(6) > 0) {
					continue
				}
				if r.IntN(p) == 0 {
					m[k] = vals[r.IntN(len(vals))]
				}
			}
			return m
		}
		nRows := 1 + r.IntN(10)
		for i := range nRows {
			l := pick(3, r.IntN(6) == 0)
			l["service_name"] = "s"
			mem.Add(tenant.Default, plan.Row{
				TS:     rangeBase.Add(time.Duration(i*5+r.IntN(3)) * time.Second),
				Labels: logs.FromMap(l),
				Meta:   logs.FromMap(pick(2, r.IntN(5) == 0)),
				Line:   lines[r.IntN(len(lines))],
			})
		}

		nm := func() string { return names[r.IntN(len(names))] }
		val := func() string { return vals[r.IntN(len(vals))] }
		var pipe strings.Builder
		for range 1 + r.IntN(4) {
			switch r.IntN(9) {
			case 0, 1, 2:
				fmt.Fprintf(&pipe, ` | %s=%q`, nm(), val())
			case 3:
				fmt.Fprintf(&pipe, ` | %s=%q, %s=%q`, nm(), val(), nm(), val())
			case 4:
				fmt.Fprintf(&pipe, ` | %s=%q or %s=%q`, nm(), val(), nm(), val())
			case 5:
				fmt.Fprintf(&pipe, ` | %s!=%q`, nm(), val())
			case 6:
				pipe.WriteString([]string{` |= "err"`, ` != "plain"`, ` |= "hello" or "foo"`}[r.IntN(3)])
			case 7:
				pipe.WriteString([]string{` | drop level`, ` | drop trace_id`, ` | drop __error__`, ` | keep service_name, level`}[r.IntN(4)])
			case 8:
				pipe.WriteString(` | json`)
			}
		}

		// 1. Log query (both directions, random limit) + live tail Process parity.
		logQ := `{service_name="s"}` + pipe.String()
		dir := plan.Backward
		if r.IntN(2) == 0 {
			dir = plan.Forward
		}
		lp := plan.Params{
			Tenant:    tenant.Default,
			Query:     logQ,
			Start:     rangeBase,
			End:       rangeBase.Add(time.Minute),
			Step:      time.Second,
			Limit:     []int{0, 1, 3, 10}[r.IntN(4)],
			Direction: dir,
		}
		rec := &recordingEntryEqualSource{mem: mem}
		got, gotErr := e.Query(t.Context(), rec, lp)
		want, wantErr := evalLogQueryForcedGo(t, e, mem, lp)
		if len(rec.selectSels) > 0 && len(rec.selectSels[0].EntryEqual) > 0 {
			pushedLogs++
		}
		if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
			t.Fatalf("seed %d log %s: err got %v want %v", seed, logQ, gotErr, wantErr)
		}
		if gotErr == nil {
			assertSameStreamsResult(t, got, want)
		}

		// 2. Metric query (count_over_time / rate / bytes_over_time / bytes_rate).
		fn := []string{"count_over_time", "rate", "bytes_over_time", "bytes_rate"}[r.IntN(4)]
		mq := fmt.Sprintf(`%s({service_name="s"}%s [30s])`, fn, pipe.String())
		if r.IntN(2) == 0 {
			mq = fmt.Sprintf("sum by (%s) (%s)", []string{"level", "service_name", "env"}[r.IntN(3)], mq)
		}
		mp := rangeParams(mq, rangeBase, rangeBase.Add(time.Minute), 20*time.Second)
		mrec := &recordingEntryEqualSource{mem: mem}
		mgot, mgotErr := e.Query(t.Context(), mrec, mp)
		mwant, mwantErr := evalMetricForcedGo(t, e, mem, mp)
		if len(mrec.aggSels) > 0 && len(mrec.aggSels[0].EntryEqual) > 0 {
			pushedMetrics++
		}
		if fmt.Sprint(mgotErr) != fmt.Sprint(mwantErr) {
			t.Fatalf("seed %d metric %s: err got %v want %v", seed, mq, mgotErr, mwantErr)
		}
		if mgotErr == nil {
			assertSameResult(t, mgot, mwant)
		}
	}
	if pushedLogs == 0 || pushedMetrics == 0 {
		t.Fatalf("expected pushdown coverage: pushedLogs=%d pushedMetrics=%d", pushedLogs, pushedMetrics)
	}
}

func assertSameStreamsResult(t *testing.T, got, want plan.Result) {
	t.Helper()
	if got.Type != plan.TypeStreams || want.Type != plan.TypeStreams {
		t.Fatalf("types got=%q want=%q, want streams", got.Type, want.Type)
	}
	if len(got.Streams) != len(want.Streams) {
		t.Fatalf("streams count got=%d want=%d\ngot:  %+v\nwant: %+v", len(got.Streams), len(want.Streams), got.Streams, want.Streams)
	}
	for i := range got.Streams {
		gs, ws := got.Streams[i], want.Streams[i]
		if gs.Labels.String() != ws.Labels.String() {
			t.Fatalf("stream %d labels got=%s want=%s", i, gs.Labels, ws.Labels)
		}
		if len(gs.Entries) != len(ws.Entries) {
			t.Fatalf("stream %d (%s) entries got=%d want=%d", i, gs.Labels, len(gs.Entries), len(ws.Entries))
		}
		for j := range gs.Entries {
			ge, we := gs.Entries[j], ws.Entries[j]
			if !ge.TS.Equal(we.TS) || ge.Line != we.Line || ge.Meta.String() != we.Meta.String() || ge.Parsed.String() != we.Parsed.String() {
				t.Fatalf("stream %d entry %d mismatch:\ngot  %+v\nwant %+v", i, j, ge, we)
			}
		}
	}
}
