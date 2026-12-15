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

	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

// recordingMetaSource wraps a MemSource and records every BucketAgg passed to
// Aggregate.
type recordingMetaSource struct {
	mem  *plan.MemSource
	aggs []plan.BucketAgg
}

func (s *recordingMetaSource) Select(ctx context.Context, sel plan.Selection) iter.Seq2[plan.Row, error] {
	return s.mem.Select(ctx, sel)
}

func (s *recordingMetaSource) Aggregate(ctx context.Context, sel plan.Selection, agg plan.BucketAgg) iter.Seq2[plan.Bucket, error] {
	s.aggs = append(s.aggs, agg)
	return s.mem.Aggregate(ctx, sel, agg)
}

// evalAllMetaOracle evaluates a metric query (RangeAgg or nested VectorAgg
// over RangeAgg) through evalAggregateRangeWithMeta(..., allMeta=true), so
// applyChecked genuinely runs with narrowed=false as an independent oracle.
func evalAllMetaOracle(t *testing.T, e *Engine, src plan.Source, p plan.Params) (plan.Result, error) {
	t.Helper()
	ctx := t.Context()
	if err := p.Validate(); err != nil {
		return plan.Result{}, err
	}
	expr, err := Parse(p.Query)
	if err != nil {
		return plan.Result{}, err
	}
	np, err := normalizeMetricParams(p)
	if err != nil {
		return plan.Result{}, err
	}
	switch ex := expr.(type) {
	case *RangeAgg:
		series, err := evalRangeAllMetaOracle(ctx, e, src, ex, np, nil)
		if err != nil {
			return plan.Result{}, err
		}
		return e.finishMetric(series, np)
	case *VectorAgg:
		es, err := evalVectorAllMetaOracle(ctx, e, src, ex, np)
		if err != nil {
			return plan.Result{}, err
		}
		res, err := e.finishMetric(es.series, np)
		if err != nil {
			return plan.Result{}, err
		}
		if np.Instant() && (ex.Func == Sort || ex.Func == SortDesc) {
			slices.SortStableFunc(res.Vector, func(x, y plan.Sample) int {
				return compareVectorValues(x.Point.V, y.Point.V, ex.Func == SortDesc)
			})
		}
		return res, nil
	default:
		t.Fatalf("evalAllMetaOracle: unsupported expr %T", expr)
		return plan.Result{}, nil
	}
}

func evalRangeAllMetaOracle(ctx context.Context, e *Engine, src plan.Source, a *RangeAgg, p plan.Params, group []string) ([]*metricSeries, error) {
	times, err := metricEvalTimes(p)
	if err != nil {
		return nil, err
	}
	windows := metricWindows(times, a.Range.Offset, a.Range.Range)
	grid, single, err := newMetricGrid(windows, a.Range.Range, p.Step)
	if err != nil {
		return nil, err
	}
	proj, filters, entryEqual, ok, err := compileAggregatePipeline(a.Range)
	if err != nil {
		return nil, err
	}
	if !ok {
		return e.evalRangeSeries(ctx, src, a, p, rangeOptions{aggregate: false, group: group, child: true})
	}
	raw, err := e.evalAggregateRangeWithMeta(ctx, src, p, a, windows, grid, single, proj, filters, entryEqual, group, true)
	if err != nil {
		return nil, err
	}
	return tagRangeSeries(raw, p, a.Range.Offset)
}

func evalVectorAllMetaOracle(ctx context.Context, e *Engine, src plan.Source, a *VectorAgg, p plan.Params) (*evalSeries, error) {
	var (
		grid   *evalGrid
		inputs []vectorInput
	)
	switch child := a.Left.(type) {
	case *RangeAgg:
		times, err := metricEvalTimes(p)
		if err != nil {
			return nil, err
		}
		var group []string
		if g, ok := injectVectorGrouping(a, child); ok {
			group = g
		}
		series, err := evalRangeAllMetaOracle(ctx, e, src, child, p, group)
		if err != nil {
			return nil, err
		}
		inputs, err = indexVectorPoints(times, series)
		if err != nil {
			return nil, err
		}
		grid = rangeGrid(times, child.Range.Offset)
	case *VectorAgg:
		es, err := evalVectorAllMetaOracle(ctx, e, src, child, p)
		if err != nil {
			return nil, err
		}
		inputs, err = indexVectorPoints(es.grid.times, es.series)
		if err != nil {
			return nil, err
		}
		grid = es.grid
	default:
		return nil, fmt.Errorf("evalVectorAllMetaOracle: unsupported child %T", a.Left)
	}
	series, err := vectorApply(ctx, a, inputs, grid.times)
	if err != nil {
		return nil, err
	}
	if err := tagSeries(series, grid); err != nil {
		return nil, err
	}
	return &evalSeries{grid: grid, series: series}, nil
}

func TestAggregateMetaKeysSelection(t *testing.T) {
	rows := []plan.Row{
		metricRowAt(rangeBase.Add(10*time.Second), "ok", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "t1"}),
	}
	tests := []struct {
		name        string
		query       string
		wantInclude bool
		wantKeys    []string
	}{
		{
			name:        "sum by stream and meta labels",
			query:       `sum by (service_name, level) (count_over_time({service_name=~".+"}[1m]))`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "level", "service_name"},
		},
		{
			name:        "sum by with unconditional drop __error__ keeps error keys for HasOmittedMeta",
			query:       `sum by (service_name, level) (count_over_time({service_name=~".+"} | drop __error__ [1m]))`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "level", "service_name"},
		},
		{
			name:        "bare sum with unconditional drop __error__ needs no metadata",
			query:       `sum(count_over_time({service_name=~".+"} | drop __error__ [1m]))`,
			wantInclude: false,
			wantKeys:    nil,
		},
		{
			name:        "bare sum without drop __error__ keeps error keys",
			query:       `sum(count_over_time({service_name=~".+"}[1m]))`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__"},
		},
		{
			name:        "conditional drop __error__ matcher still keeps error keys",
			query:       `sum by (service_name) (count_over_time({service_name=~".+"} | drop __error__=~"other.*" [1m]))`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "service_name"},
		},
		{
			name:        "extracted collision key includes base key",
			query:       `sum by (service_name, level_extracted) (count_over_time({service_name=~".+"}[1m]))`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "level", "level_extracted", "service_name"},
		},
		{
			name:        "nested count over sum by narrows to inner sum keys",
			query:       `count(sum by (level) (count_over_time({service_name=~".+"}[1m])))`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "level"},
		},
		{
			name:        "nested topk over sum by narrows to inner sum keys",
			query:       `topk(5, sum by (service_name) (count_over_time({service_name=~".+"}[1m])))`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "service_name"},
		},
		{
			name:        "without falls back to all metadata",
			query:       `sum without (trace_id) (count_over_time({service_name=~".+"}[1m]))`,
			wantInclude: true,
			wantKeys:    nil,
		},
		{
			name:        "ungrouped without keep falls back to all metadata",
			query:       `count_over_time({service_name=~".+"}[1m])`,
			wantInclude: true,
			wantKeys:    nil,
		},
		{
			name:        "non-sum outer agg without keep falls back to all metadata",
			query:       `avg by (service_name) (count_over_time({service_name=~".+"}[1m]))`,
			wantInclude: true,
			wantKeys:    nil,
		},
		{
			name:        "ungrouped with keep narrows to keep targets plus specials",
			query:       `count_over_time({service_name=~".+"} | keep service_name, level_extracted [1m])`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "__preserve_error__", "level", "level_extracted", "service_name"},
		},
		{
			name:        "chained keeps intersect target names",
			query:       `count_over_time({service_name=~".+"} | keep service_name, level | keep level=~"info|error" [1m])`,
			wantInclude: true,
			wantKeys:    []string{"__error__", "__error_details__", "__preserve_error__", "level"},
		},
	}

	e := testEngine()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := plan.NewMemSource()
			mem.Add(tenant.Default, rows...)
			src := &recordingMetaSource{mem: mem}
			p := rangeParams(tc.query, rangeBase, rangeBase.Add(time.Minute), 30*time.Second)
			mustQuery(t, e, src, p)
			if len(src.aggs) != 1 {
				t.Fatalf("Aggregate calls = %d, want 1", len(src.aggs))
			}
			got := src.aggs[0]
			if got.IncludeMeta != tc.wantInclude {
				t.Errorf("IncludeMeta = %v, want %v", got.IncludeMeta, tc.wantInclude)
			}
			if !slices.Equal(got.MetaKeys, tc.wantKeys) {
				t.Errorf("MetaKeys = %v, want %v", got.MetaKeys, tc.wantKeys)
			}
		})
	}
}

// TestMetaKeysDifferentialAgainstAllMeta verifies that narrowed MetaKeys
// produces results (and errors) identical to the independent all-metadata
// oracle (evalAggregateRangeWithMeta(..., true)) across grouping modes, nested
// aggregations, drop/keep stages, _extracted collisions, empty stream labels,
// and __error__/__error_details__ metadata.
func TestMetaKeysDifferentialAgainstAllMeta(t *testing.T) {
	base := rangeBase
	baseRows := []plan.Row{
		metricRowAt(base.Add(5*time.Second), "msg-1", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "t1", "req_id": "r1"}),
		metricRowAt(base.Add(10*time.Second), "msg-2", map[string]string{"service_name": "api", "level": "error"}, map[string]string{"trace_id": "t2", "req_id": "r2"}),
		metricRowAt(base.Add(15*time.Second), "msg-3", map[string]string{"service_name": "web"}, map[string]string{"trace_id": "t3", "level": "warn"}),
		metricRowAt(base.Add(20*time.Second), "msg-4", map[string]string{"service_name": "api", "level": "stream_lv"}, map[string]string{"trace_id": "t4", "level": "meta_lv"}),
		metricRowAt(base.Add(25*time.Second), "msg-5", map[string]string{"service_name": "api", "level": "stream_lv"}, map[string]string{"trace_id": "t5", "level": "from_base", "level_extracted": "direct"}),
		metricRowAt(base.Add(30*time.Second), "mixed-mut", map[string]string{"service_name": "mixed_empty", "level": ""}, map[string]string{"trace_id": "tm1"}),
		metricRowAt(base.Add(31*time.Second), "mixed-unmut", map[string]string{"service_name": "mixed_empty", "level": ""}, nil),
		metricRowAt(base.Add(30*time.Second), "msg-6", map[string]string{"service_name": "empty_svc", "empty": ""}, map[string]string{"trace_id": "t6"}),
		metricRowAt(base.Add(35*time.Second), "msg-7", map[string]string{"service_name": "empty_svc2", "empty": ""}, nil),
		metricRowAt(base.Add(40*time.Second), "dup", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "td1"}),
		metricRowAt(base.Add(40*time.Second), "dup", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "td1"}),
		metricRowAt(base.Add(40*time.Second), "dup", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "td2"}),
		metricRowAt(base.Add(45*time.Second), "details", map[string]string{"service_name": "web"}, map[string]string{"trace_id": "t7", "__error_details__": "d1", "__preserve_error__": "yes"}),
		metricRowAt(base.Add(46*time.Second), "details-only", map[string]string{"service_name": "web"}, map[string]string{"__error_details__": "d2"}),
		metricRowAt(base.Add(47*time.Second), "details-col", map[string]string{"service_name": "errdet", "__error_details__": "stream_det"}, map[string]string{"trace_id": "t7b", "__error_details__": "meta_det"}),
		metricRowAt(base.Add(50*time.Second), "empty-meta", map[string]string{"service_name": "web"}, map[string]string{"trace_id": "t8", "level": ""}),
	}
	errorRow := metricRowAt(base.Add(12*time.Second), "err-row", map[string]string{"service_name": "errsvc", "level": "error"}, map[string]string{"trace_id": "te1", "__error__": "meta_boom", "__error_details__": "bad"})
	collidingErrorRow := metricRowAt(base.Add(14*time.Second), "err-col", map[string]string{"service_name": "errcol", "__error__": "stream_err"}, map[string]string{"trace_id": "te2", "__error__": "meta_err"})

	queries := []string{
		`sum by (service_name, level) (count_over_time({service_name=~".+"}[30s]))`,
		`sum by (service_name, level) (count_over_time({service_name=~".+"} | drop __error__ [30s]))`,
		`sum by (service_name, level_extracted) (count_over_time({service_name=~".+"}[30s]))`,
		`sum by (service_name, empty) (count_over_time({service_name=~".+"}[30s]))`,
		`sum by (service_name, __error__) (count_over_time({service_name=~".+"}[30s]))`,
		`sum by (service_name, __error___extracted) (count_over_time({service_name=~".+"}[30s]))`,
		`sum by (service_name, __error_details___extracted) (count_over_time({service_name=~".+"}[30s]))`,
		`sum(count_over_time({service_name=~".+"}[30s]))`,
		`sum by () (count_over_time({service_name=~".+"}[30s]))`,
		`sum by () (count_over_time({service_name=~".+"} | drop __error__ [30s]))`,
		`sum(count_over_time({service_name=~".+"} | drop __error__ [30s]))`,
		`sum by (service_name) (rate({service_name=~".+"}[30s]))`,
		`sum by (service_name, level) (bytes_over_time({service_name=~".+"}[30s]))`,
		`sum by (service_name) (bytes_rate({service_name=~".+"}[30s]))`,
		`sum without (trace_id) (count_over_time({service_name=~".+"}[30s]))`,
		`count_over_time({service_name=~".+"}[30s])`,
		`count_over_time({service_name=~".+"} | keep service_name, level [30s])`,
		`count_over_time({service_name=~".+"} | keep service_name, level_extracted [30s])`,
		`count_over_time({service_name=~".+"} | keep service_name | drop __error__ [30s])`,
		`sum by (service_name, level) (count_over_time({service_name=~".+"} | drop level=~"warn" [30s]))`,
		`sum by (service_name, level) (count_over_time({service_name=~".+"} | drop __error__=~"meta_.*" [30s]))`,
		`sum by (service_name, level) (count_over_time({service_name=~".+"} | drop __error__=~"other.*" [30s]))`,
		`sum by (service_name) (sum by (service_name, level) (count_over_time({service_name=~".+"}[30s])))`,
		`count(sum by (level) (count_over_time({service_name=~".+"}[30s])))`,
		`topk(3, sum by (service_name) (count_over_time({service_name=~".+"}[30s])))`,
		`avg by (service_name) (count_over_time({service_name=~".+"}[30s]))`,
		`max by (service_name) (count_over_time({service_name=~".+"}[30s]))`,
		`avg by (service_name) (count_over_time({service_name=~".+"} | keep service_name, level [30s]))`,
	}

	datasets := []struct {
		name string
		rows []plan.Row
	}{
		{"clean-and-collisions", append(slices.Clone(baseRows), collidingErrorRow)},
		{"with-meta-error", append(slices.Clone(baseRows), errorRow, collidingErrorRow)},
	}

	e := testEngine()
	for _, ds := range datasets {
		t.Run(ds.name, func(t *testing.T) {
			mem := plan.NewMemSource()
			mem.Add(tenant.Default, ds.rows...)

			for _, q := range queries {
				modes := []struct {
					name   string
					params plan.Params
				}{
					{"range", rangeParams(q, base, base.Add(time.Minute), 15*time.Second)},
					{"instant", instantParams(q, base.Add(time.Minute))},
				}
				for _, m := range modes {
					t.Run(m.name+"/"+q, func(t *testing.T) {
						gotSrc := &recordingMetaSource{mem: mem}
						got, gotErr := e.Query(t.Context(), gotSrc, m.params)
						want, wantErr := evalAllMetaOracle(t, e, mem, m.params)
						if (gotErr != nil) != (wantErr != nil) {
							t.Fatalf("err mismatch: got %v, want %v", gotErr, wantErr)
						}
						if gotErr != nil {
							if gotErr.Error() != wantErr.Error() {
								t.Fatalf("error text mismatch:\ngot:  %s\nwant: %s", gotErr, wantErr)
							}
							return
						}
						assertSameResult(t, got, want)
					})
				}
			}
		})
	}
}

// TestMetaKeysEmptyBaseLabelNoRerun verifies that empty grouped base labels
// (both with omitted metadata and without metadata) never trigger a full
// all-metadata rerun because Bucket.HasOmittedMeta carries the mutation bit.
func TestMetaKeysEmptyBaseLabelNoRerun(t *testing.T) {
	base := rangeBase
	mem := plan.NewMemSource()
	for i := range 500 {
		mem.Add(tenant.Default, metricRowAt(
			base.Add(time.Duration(i)*10*time.Millisecond),
			"ok",
			map[string]string{"service_name": "api", "level": "info"},
			map[string]string{"trace_id": fmt.Sprintf("t%04d", i)},
		))
	}
	// Mix one empty grouped base label with no metadata and one with omitted trace_id.
	mem.Add(tenant.Default,
		metricRowAt(base.Add(10*time.Second), "empty-no-meta", map[string]string{"service_name": "api", "level": ""}, nil),
		metricRowAt(base.Add(11*time.Second), "empty-with-meta", map[string]string{"service_name": "api", "level": ""}, map[string]string{"trace_id": "t-empty"}),
	)
	q := `sum by (service_name, level) (count_over_time({service_name="api"}[1m]))`
	p := rangeParams(q, base, base.Add(time.Minute), 30*time.Second)
	e := testEngine()

	src := &recordingMetaSource{mem: mem}
	got, err := e.Query(t.Context(), src, p)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(src.aggs) != 1 || len(src.aggs[0].MetaKeys) == 0 {
		t.Fatalf("Aggregate calls = %+v, want exactly 1 narrowed call with no rerun", src.aggs)
	}
	want, err := evalAllMetaOracle(t, e, mem, p)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
	assertSameResult(t, got, want)
}

// TestMetaKeysMultiWindow exercises the per-window Aggregate loop (single ==
// false, triggered by a range wider than maxBucketsPerWindow steps: [1001s] at
// 1s step over a 4-point output range), asserting exact call counts and a late
// fallback in the final window.
func TestMetaKeysMultiWindow(t *testing.T) {
	base := rangeBase
	e := testEngine()
	q := `sum by (service_name, level) (count_over_time({service_name="api"}[1001s]))`
	// 4 evaluation times: base, base+1s, base+2s, base+3s (4 windows).
	p := rangeParams(q, base, base.Add(3*time.Second), time.Second)

	t.Run("no-fallback-and-empty-base-label", func(t *testing.T) {
		mem := plan.NewMemSource()
		mem.Add(tenant.Default,
			metricRowAt(base.Add(-10*time.Second), "r0", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "t0"}),
			metricRowAt(base.Add(1*time.Second), "r1", map[string]string{"service_name": "api", "level": ""}, nil),
			metricRowAt(base.Add(2*time.Second), "r2", map[string]string{"service_name": "api", "level": ""}, map[string]string{"trace_id": "t2"}),
			metricRowAt(base.Add(3*time.Second), "r3", map[string]string{"service_name": "api", "level": "error"}, map[string]string{"trace_id": "t3"}),
		)
		src := &recordingMetaSource{mem: mem}
		got, err := e.Query(t.Context(), src, p)
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		if len(src.aggs) != 4 {
			t.Fatalf("Aggregate calls = %d, want 4 (one per window, no fallback)", len(src.aggs))
		}
		for i, agg := range src.aggs {
			if !agg.IncludeMeta || len(agg.MetaKeys) == 0 {
				t.Errorf("call %d = %+v, want narrowed MetaKeys", i, agg)
			}
		}
		want, err := evalAllMetaOracle(t, e, mem, p)
		if err != nil {
			t.Fatalf("oracle: %v", err)
		}
		assertSameResult(t, got, want)
	})

	t.Run("late-fallback-on-final-window-error", func(t *testing.T) {
		mem := plan.NewMemSource()
		mem.Add(tenant.Default,
			metricRowAt(base.Add(-10*time.Second), "r0", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "t0"}),
			// Error with omitted trace_id appears only in the 4th window (base+3s).
			metricRowAt(base.Add(3*time.Second), "r3-err", map[string]string{"service_name": "api", "level": "error"}, map[string]string{"trace_id": "late-trace", "__error__": "late_boom"}),
		)
		src := &recordingMetaSource{mem: mem}
		_, gotErr := e.Query(t.Context(), src, p)
		_, wantErr := evalAllMetaOracle(t, e, mem, p)
		if gotErr == nil || wantErr == nil {
			t.Fatalf("expected error from both paths: got=%v want=%v", gotErr, wantErr)
		}
		if gotErr.Error() != wantErr.Error() {
			t.Fatalf("error text mismatch:\ngot:  %s\nwant: %s", gotErr, wantErr)
		}
		if !strings.Contains(gotErr.Error(), `trace_id="late-trace"`) {
			t.Fatalf("error lost omitted trace_id: %s", gotErr)
		}
		// 4 narrowed per-window calls (windows 0..3; window 3 triggers fallback)
		// + 4 all-meta per-window retry calls (windows 0..3; window 3 fails) = 8 calls.
		if len(src.aggs) != 8 {
			t.Fatalf("Aggregate calls = %d, want 8 (4 narrowed + 4 all-meta retry)", len(src.aggs))
		}
		for i := range 4 {
			if len(src.aggs[i].MetaKeys) == 0 {
				t.Errorf("narrowed call %d had empty MetaKeys: %+v", i, src.aggs[i])
			}
		}
		for i := 4; i < 8; i++ {
			if !src.aggs[i].IncludeMeta || len(src.aggs[i].MetaKeys) != 0 {
				t.Errorf("retry call %d = %+v, want all-meta (IncludeMeta=true, MetaKeys=nil)", i, src.aggs[i])
			}
		}
	})
}

func TestMetaKeysGappedWindowsWithErrorInGap(t *testing.T) {
	// Gapped range: count_over_time(...[1s]) with step=2s evaluates
	// (base-1s, base], (base+1s, base+2s], (base+3s, base+4s]. The __error__
	// row at base+500ms sits in the gap and must not fail the narrowed query.
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	mem := plan.NewMemSource()
	mem.Add(tenant.Default,
		metricRowAt(base, "ok1", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "t1"}),
		metricRowAt(base.Add(500*time.Millisecond), "gap-err", map[string]string{"service_name": "api", "level": "error"}, map[string]string{"trace_id": "t2", "__error__": "gap_only"}),
		metricRowAt(base.Add(2*time.Second), "ok2", map[string]string{"service_name": "api", "level": "info"}, map[string]string{"trace_id": "t3"}),
	)
	q := `sum by (service_name, level) (count_over_time({service_name="api"}[1s]))`
	p := rangeParams(q, base, base.Add(4*time.Second), 2*time.Second)
	e := testEngine()

	gotSrc := &recordingMetaSource{mem: mem}
	got := mustQuery(t, e, gotSrc, p)
	want, err := evalAllMetaOracle(t, e, mem, p)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
	assertSameResult(t, got, want)
	if len(gotSrc.aggs) != 1 || !slices.Equal(gotSrc.aggs[0].MetaKeys, []string{"__error__", "__error_details__", "level", "service_name"}) {
		t.Fatalf("aggs = %+v, want 1 narrowed call with [__error__ __error_details__ level service_name]", gotSrc.aggs)
	}
}

// TestAggregateMetaKeysRandom fuzzes 5,000 random combinations of stream
// labels (including empty values and special/collision names), structured
// metadata, drop/keep pipelines and sum groupings, asserting exact equality
// with evalAggregateRangeWithMeta(..., true) on both results and error texts,
// and asserting zero reruns on every non-error query.
func TestAggregateMetaKeysRandom(t *testing.T) {
	e := testEngine()
	names := []string{
		"level",
		"level_extracted",
		"a",
		"b",
		"trace_id",
		"__error__",
		"__error_details__",
		"__preserve_error__",
		"level_extracted_extracted",
	}
	vals := []string{"", "x", "y"}

	narrowed := 0
	for seed := range uint64(5000) {
		r := rand.New(rand.NewPCG(seed, 3))
		mem := plan.NewMemSource()
		pick := func(p int, special bool) map[string]string {
			m := make(map[string]string)
			for _, k := range names {
				if strings.HasPrefix(k, "__") && (!special || r.IntN(6) > 0) {
					continue
				}
				if r.IntN(p) == 0 {
					m[k] = vals[r.IntN(len(vals))]
				}
			}
			return m
		}
		for i := range 1 + r.IntN(4) {
			l := pick(3, r.IntN(4) == 0)
			l["service_name"] = "s"
			mem.Add(tenant.Default, metricRowAt(
				rangeBase.Add(time.Duration(5+i*9)*time.Second),
				fmt.Sprintf("m%d", i%2),
				l,
				pick(2, r.IntN(2) == 0),
			))
		}

		nm := func() string { return names[r.IntN(len(names))] }
		tgt := func() string {
			s := nm()
			switch r.IntN(4) {
			case 0:
				s += `="x"`
			case 1:
				s += `=""`
			case 2:
				s += `!="x"`
			}
			return s
		}
		var stages strings.Builder
		for range r.IntN(3) {
			stages.WriteString([]string{" | drop ", " | keep ", " | drop __error__, "}[r.IntN(3)])
			stages.WriteString(tgt())
			if r.IntN(2) == 0 {
				stages.WriteString(", ")
				stages.WriteString(tgt())
			}
		}
		q := fmt.Sprintf(`count_over_time({service_name="s"}%s [30s])`, stages.String())
		switch r.IntN(5) {
		case 0, 1:
			q = fmt.Sprintf("sum by (%s, %s) (%s)", nm(), nm(), q)
		case 2:
			q = "sum by () (" + q + ")"
		case 3:
			q = "sum by (" + nm() + ") (" + q + ")"
		}
		p := rangeParams(q, rangeBase, rangeBase.Add(time.Minute), 20*time.Second)

		gotSrc := &recordingMetaSource{mem: mem}
		got, gotErr := e.Query(t.Context(), gotSrc, p)
		want, wantErr := evalAllMetaOracle(t, e, mem, p)
		if len(gotSrc.aggs) > 0 && (!gotSrc.aggs[0].IncludeMeta || len(gotSrc.aggs[0].MetaKeys) > 0) {
			narrowed++
		}
		if gotErr == nil && len(gotSrc.aggs) > 1 {
			t.Fatalf("seed %d query %s triggered unexpected rerun (%d calls) on non-error query", seed, q, len(gotSrc.aggs))
		}
		if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
			t.Fatalf("seed %d query %s\nerr got  %v\nerr want %v", seed, q, gotErr, wantErr)
		}
		if gotErr == nil {
			assertSameResult(t, got, want)
		}
	}
	if narrowed == 0 {
		t.Fatal("expected narrowed MetaKeys calls in random suite, got 0")
	}
}
