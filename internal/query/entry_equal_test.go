package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/config"
	"github.com/nathabonfim59/parkana/internal/logql"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/plan/plantest"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func TestEntryEqualSQLShape(t *testing.T) {
	base := plantest.T0
	sel := plan.Selection{
		Tenant:   tenant.Default,
		Matchers: []plan.Matcher{plan.MustMatcher(plan.MatchEqual, "service_name", "api")},
		EntryEqual: []plan.EntryEqual{
			{Name: "level", Value: "error"},
			{Name: "Level", Value: "High"},
			{Name: "trace_id", Value: "t'1"},
		},
		From:    base,
		Through: base.Add(time.Hour),
	}
	groups := []fileGroup{
		{promoted: []string{"level"}, paths: []string{"/a.parquet"}},
		{promoted: nil, paths: []string{"/b.parquet"}},
	}
	q := selectSQL(sel, groups)
	// First group promotes exact-case "level" (not "Level"), second promotes nothing.
	if !strings.Contains(q.sql, `coalesce("level", "labels"[?], "meta"[?], '') = ?`) {
		t.Errorf("promoted level predicate missing from SQL:\n%s", q.sql)
	}
	if strings.Contains(q.sql, `coalesce("Level"`) {
		t.Errorf("unpromoted case variant Level spliced as column:\n%s", q.sql)
	}
	if strings.Contains(q.sql, "t'1") || strings.Contains(q.sql, "trace_id") {
		t.Errorf("client string leaked into SQL text instead of bound params:\n%s", q.sql)
	}
	// Every value and map key must appear in bound args.
	wantArgs := []any{"level", "error", "Level", "High", "trace_id", "t'1"}
	for _, want := range wantArgs {
		if !slices.Contains(q.args, want) {
			t.Errorf("bound args missing %#v: %#v", want, q.args)
		}
	}
}

func TestEntryEqualDuckDBSemantics(t *testing.T) {
	base := plantest.T0
	lbl := func(kv ...string) logs.Labels {
		m := make(map[string]string, len(kv)/2)
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return logs.FromMap(m)
	}

	// Build files exercising every resolution rule:
	// - promoted empty stream label ("level"="") overriding non-empty meta ("level"="error")
	// - map-only empty stream label ("env"="") overriding non-empty meta ("env"="prod")
	// - absent stream label falling back to meta (non-empty and empty)
	// - mixed promotions across files in the same stream ("level" promoted vs map vs "Level" promoted)
	// - duplicates differing only in metadata
	files := []plantest.File{
		{
			Tenant:   tenant.Default,
			Stream:   "api",
			Promoted: []string{"level"},
			Rows: []plan.Row{
				{TS: base, Labels: lbl("service_name", "api", "level", ""), Meta: lbl("level", "error", "trace_id", "t1"), Line: "promoted-empty-base"},
				{TS: base.Add(time.Second), Labels: lbl("service_name", "api", "level", "info"), Meta: lbl("level", "error", "trace_id", "t1"), Line: "promoted-nonempty-base"},
				{TS: base.Add(2 * time.Second), Labels: lbl("service_name", "api"), Meta: lbl("level", "error", "trace_id", "t2"), Line: "promoted-absent-meta-error"},
				{TS: base.Add(3 * time.Second), Labels: lbl("service_name", "api", "env", ""), Meta: lbl("env", "prod", "trace_id", ""), Line: "map-empty-base"},
				{TS: base.Add(4 * time.Second), Labels: lbl("service_name", "api"), Meta: nil, Line: "no-meta"},
			},
		},
		{
			Tenant:   tenant.Default,
			Stream:   "api",
			Promoted: nil,
			Rows: []plan.Row{
				{TS: base.Add(5 * time.Second), Labels: lbl("service_name", "api", "level", ""), Meta: lbl("level", "error", "trace_id", "t3"), Line: "map-empty-level"},
				{TS: base.Add(6 * time.Second), Labels: lbl("service_name", "api", "level", "error"), Meta: lbl("trace_id", "t3"), Line: "map-level-error"},
				{TS: base.Add(6 * time.Second), Labels: lbl("service_name", "api", "level", "error"), Meta: lbl("trace_id", "t4"), Line: "map-level-error"},
				{TS: base.Add(6 * time.Second), Labels: lbl("service_name", "api", "level", "error"), Meta: lbl("trace_id", "t4"), Line: "map-level-error"},
			},
		},
		{
			Tenant:   tenant.Default,
			Stream:   "api",
			Promoted: []string{"Level"},
			Rows: []plan.Row{
				{TS: base.Add(7 * time.Second), Labels: lbl("service_name", "api", "Level", "High"), Meta: lbl("level", "error", "trace_id", "t5"), Line: "case-promoted-Level"},
				{TS: base.Add(8 * time.Second), Labels: lbl("service_name", "api", "Level", "Low", "level", "info"), Meta: lbl("trace_id", "t5"), Line: "case-both"},
			},
		},
	}

	env := openSourceEnv(t, files, defaultStreamLabels)
	ref := plantest.Mem(files)

	cases := []struct {
		name string
		eqs  []plan.EntryEqual
	}{
		{"level=error", []plan.EntryEqual{{Name: "level", Value: "error"}}},
		{"level=empty", []plan.EntryEqual{{Name: "level", Value: ""}}},
		{"level=info", []plan.EntryEqual{{Name: "level", Value: "info"}}},
		{"Level=High", []plan.EntryEqual{{Name: "Level", Value: "High"}}},
		{"Level=empty-and-level=error", []plan.EntryEqual{{Name: "Level", Value: ""}, {Name: "level", Value: "error"}}},
		{"env=prod", []plan.EntryEqual{{Name: "env", Value: "prod"}}},
		{"env=empty", []plan.EntryEqual{{Name: "env", Value: ""}}},
		{"trace_id=t1", []plan.EntryEqual{{Name: "trace_id", Value: "t1"}}},
		{"trace_id=t4", []plan.EntryEqual{{Name: "trace_id", Value: "t4"}}},
		{"trace_id=empty", []plan.EntryEqual{{Name: "trace_id", Value: ""}}},
		{"trace_id=miss", []plan.EntryEqual{{Name: "trace_id", Value: "missing"}}},
	}

	// Invalid UTF-8 EntryEqual names or values are rejected by validation on both Select and Aggregate.
	for _, bad := range []plan.EntryEqual{
		{Name: "trace_id", Value: "\xff\xfe"},
		{Name: "\xff", Value: ""},
		{Name: "\xff", Value: "x"},
	} {
		sel := plan.Selection{
			Tenant:     tenant.Default,
			Matchers:   []plan.Matcher{plan.MustMatcher(plan.MatchEqual, "service_name", "api")},
			EntryEqual: []plan.EntryEqual{bad},
			From:       base.Add(-time.Minute),
			Through:    base.Add(time.Hour),
		}
		if _, err := collectRows(env.source.Select(t.Context(), sel)); err == nil {
			t.Errorf("Select accepted invalid UTF-8 EntryEqual %+v", bad)
		}
		if _, err := collectBuckets(env.source.Aggregate(t.Context(), sel, plan.BucketAgg{Width: time.Minute, Origin: base})); err == nil {
			t.Errorf("Aggregate accepted invalid UTF-8 EntryEqual %+v", bad)
		}
	}

	rowKeys := func(rs []plan.Row) []string {
		out := make([]string, len(rs))
		for i, r := range rs {
			out[i] = r.TS.UTC().Format(time.RFC3339Nano) + "|" + r.Labels.String() + "|" + r.Meta.String() + "|" + r.Line
		}
		slices.Sort(out)
		return out
	}
	bucketKeys := func(bs []plan.Bucket) []string {
		out := make([]string, len(bs))
		for i, b := range bs {
			out[i] = metaBucketKey(b)
		}
		slices.Sort(out)
		return out
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, dir := range []plan.Direction{plan.Forward, plan.Backward} {
				sel := plan.Selection{
					Tenant:     tenant.Default,
					Matchers:   []plan.Matcher{plan.MustMatcher(plan.MatchEqual, "service_name", "api")},
					EntryEqual: tc.eqs,
					From:       base.Add(-time.Minute),
					Through:    base.Add(time.Hour),
					Direction:  dir,
				}
				got, err := collectRows(env.source.Select(t.Context(), sel))
				if err != nil {
					t.Fatalf("Select (%s): %v", dir, err)
				}
				want, err := collectRows(ref.Select(t.Context(), sel))
				if err != nil {
					t.Fatalf("ref Select (%s): %v", dir, err)
				}
				if !slices.Equal(rowKeys(got), rowKeys(want)) {
					t.Errorf("Select (%s) mismatch:\ngot  %v\nwant %v", dir, rowKeys(got), rowKeys(want))
				}
			}

			sel := plan.Selection{
				Tenant:     tenant.Default,
				Matchers:   []plan.Matcher{plan.MustMatcher(plan.MatchEqual, "service_name", "api")},
				EntryEqual: tc.eqs,
				From:       base.Add(-time.Minute),
				Through:    base.Add(time.Hour),
			}
			for _, agg := range []plan.BucketAgg{
				{Width: time.Minute, Origin: base},
				{Width: time.Minute, Origin: base, IncludeMeta: true},
				// Project away trace_id while filtering by trace_id (or level):
				// EntryEqual must run before MetaKeys projection.
				{Width: time.Minute, Origin: base, IncludeMeta: true, MetaKeys: []string{"level"}},
			} {
				got, err := collectBuckets(env.source.Aggregate(t.Context(), sel, agg))
				if err != nil {
					t.Fatalf("Aggregate (%+v): %v", agg, err)
				}
				want, err := collectBuckets(ref.Aggregate(t.Context(), sel, agg))
				if err != nil {
					t.Fatalf("ref Aggregate (%+v): %v", agg, err)
				}
				if !slices.Equal(bucketKeys(got), bucketKeys(want)) {
					t.Errorf("Aggregate (%+v) mismatch:\ngot  %v\nwant %v", agg, bucketKeys(got), bucketKeys(want))
				}
			}
		})
	}
}

// TestEntryEqualEndToEndDuckDBVsGo runs LogQL queries through the real DuckDB
// source with mixed promoted/map-only Parquet files, comparing pushed
// EntryEqual (plus pushed Limit and Aggregate) against forced Go-stage
// evaluation (via a leading no-op special-label barrier `| __never__=""`).
func TestEntryEqualEndToEndDuckDBVsGo(t *testing.T) {
	base := plantest.T0
	r := rand.New(rand.NewPCG(42, 7))
	vals := []string{"", "info", "error", "x"}
	traceVals := []string{"t1", "t2", "t3", ""}

	makeRows := func(offset time.Duration, n int) []plan.Row {
		rows := make([]plan.Row, n)
		for i := range n {
			l := map[string]string{"service_name": "api"}
			if r.IntN(3) > 0 {
				l["level"] = vals[r.IntN(len(vals))]
			}
			if r.IntN(2) == 0 {
				l["env"] = vals[r.IntN(len(vals))]
			}
			m := map[string]string{}
			if r.IntN(2) == 0 {
				m["level"] = vals[r.IntN(len(vals))]
			}
			if r.IntN(2) == 0 {
				m["trace_id"] = traceVals[r.IntN(len(traceVals))]
			}
			if r.IntN(3) == 0 {
				m["env"] = vals[r.IntN(len(vals))]
			}
			rows[i] = plan.Row{
				TS:     base.Add(offset + time.Duration(i)*time.Second),
				Labels: logs.FromMap(l),
				Meta:   logs.FromMap(m),
				Line:   fmt.Sprintf("msg %d %s", i, []string{"ok", "err"}[i%2]),
			}
		}
		return rows
	}

	files := []plantest.File{
		{Tenant: tenant.Default, Stream: "api", Promoted: []string{"level"}, Rows: makeRows(0, 30)},
		{Tenant: tenant.Default, Stream: "api", Promoted: nil, Rows: makeRows(15*time.Second, 30)},
		{Tenant: tenant.Default, Stream: "api", Promoted: []string{"env"}, Rows: makeRows(30*time.Second, 30)},
	}
	env := openSourceEnv(t, files, defaultStreamLabels)
	eng := logql.New(config.LogQL{MaxSeries: 500})

	streamKey := func(res plan.Result) []string {
		var out []string
		for _, s := range res.Streams {
			for _, e := range s.Entries {
				out = append(out, fmt.Sprintf("%s|%d|%s|%s|%s",
					s.Labels.String(), e.TS.UnixMicro(), e.Meta.String(), e.Parsed.String(), e.Line))
			}
		}
		return out
	}
	matrixKey := func(res plan.Result) []string {
		var out []string
		for _, s := range res.Matrix {
			var pts []string
			for _, pt := range s.Points {
				pts = append(pts, fmt.Sprintf("%d=%.6f", pt.T.UnixMicro(), pt.V))
			}
			out = append(out, s.Metric.String()+"|"+strings.Join(pts, ","))
		}
		return out
	}

	names := []string{"level", "env", "trace_id", "absent"}
	qvals := []string{"", "info", "error", "t1", "t2", "missing"}
	for i := range 60 {
		var pipe strings.Builder
		for range 1 + r.IntN(3) {
			if r.IntN(4) == 0 {
				pipe.WriteString(` |= "err"`)
				continue
			}
			fmt.Fprintf(&pipe, ` | %s=%q`, names[r.IntN(len(names))], qvals[r.IntN(len(qvals))])
		}

		dir := plan.Backward
		if i%2 == 0 {
			dir = plan.Forward
		}
		limit := []int{0, 1, 5, 25}[i%4]
		baseP := plan.Params{
			Tenant:    tenant.Default,
			Start:     base,
			End:       base.Add(2 * time.Minute),
			Step:      time.Second,
			Direction: dir,
			Limit:     limit,
		}
		pushedP := baseP
		pushedP.Query = `{service_name="api"}` + pipe.String()
		goP := baseP
		goP.Query = `{service_name="api"} | __never__=""` + pipe.String()

		got, err := eng.Query(t.Context(), env.source, pushedP)
		if err != nil {
			t.Fatalf("case %d pushed %s: %v", i, pushedP.Query, err)
		}
		want, err := eng.Query(t.Context(), env.source, goP)
		if err != nil {
			t.Fatalf("case %d go %s: %v", i, goP.Query, err)
		}
		if limit == 0 {
			gk, wk := streamKey(got), streamKey(want)
			slices.Sort(gk)
			slices.Sort(wk)
			if !slices.Equal(gk, wk) {
				t.Fatalf("case %d %s mismatch:\ngot  %v\nwant %v", i, pushedP.Query, gk, wk)
			}
		} else {
			// With a limit, exact entry count and timestamp sequence must match
			// (ties at the same timestamp have unspecified order).
			countTS := func(res plan.Result) []int64 {
				var ts []int64
				for _, s := range res.Streams {
					for _, e := range s.Entries {
						ts = append(ts, e.TS.UnixMicro())
					}
				}
				slices.Sort(ts)
				return ts
			}
			if gts, wts := countTS(got), countTS(want); !slices.Equal(gts, wts) {
				t.Fatalf("case %d %s (limit=%d dir=%s) TS mismatch:\ngot  %v\nwant %v", i, pushedP.Query, limit, dir, gts, wts)
			}
		}

		// Also verify Aggregate metric query parity with MetaKeys projection.
		fn := []string{"count_over_time", "rate", "bytes_over_time", "bytes_rate"}[i%4]
		mp := plan.Params{
			Tenant: tenant.Default,
			Start:  base,
			End:    base.Add(time.Minute),
			Step:   20 * time.Second,
		}
		mpPushed := mp
		mpPushed.Query = fmt.Sprintf(`sum by (level) (%s({service_name="api"}%s [30s]))`, fn, pipe.String())
		mpGo := mp
		mpGo.Query = fmt.Sprintf(`sum by (level) (%s({service_name="api"} | __never__=""%s [30s]))`, fn, pipe.String())
		mgot, err := eng.Query(t.Context(), env.source, mpPushed)
		if err != nil {
			t.Fatalf("case %d pushed metric %s: %v", i, mpPushed.Query, err)
		}
		mwant, err := eng.Query(t.Context(), env.source, mpGo)
		if err != nil {
			t.Fatalf("case %d go metric %s: %v", i, mpGo.Query, err)
		}
		if gk, wk := matrixKey(mgot), matrixKey(mwant); !slices.Equal(gk, wk) {
			t.Fatalf("case %d metric %s mismatch:\ngot  %v\nwant %v", i, mpPushed.Query, gk, wk)
		}
	}
}

// TestNonPortableRegexpDecidedInGo covers regexps DuckDB and Go disagree on:
// Go folds U+1C89 and U+1C8A together, DuckDB does not. The engine must not let
// storage limit or count rows it has only decided the DuckDB way.
func TestNonPortableRegexpDecidedInGo(t *testing.T) {
	row := func(at time.Duration, v string) plan.Row {
		return plan.Row{
			TS: plantest.T0.Add(at), Line: v,
			Labels: logs.FromMap(map[string]string{"service_name": "s", "level": v}),
			Meta:   logs.FromMap(map[string]string{"trace_id": "hit"}),
		}
	}
	files := []plantest.File{
		{Tenant: tenant.Default, Stream: "s", Promoted: []string{"level"}, Rows: []plan.Row{row(time.Minute, "info"), row(9*time.Minute, "ᲊ")}},
		{Tenant: tenant.Default, Stream: "s", Rows: []plan.Row{row(time.Minute, "info")}}, // a stored duplicate
	}
	env := newBackendEnv(t, backendFS, files)
	ref := plantest.Mem(files)
	eng := logql.New(config.LogQL{MaxEntries: 100, MaxSeries: 100})
	for _, tc := range []struct {
		name, query string
		rows        int
	}{
		{"selector", `{service_name="s",level!~"(?i)` + "Ᲊ" + `"}`, 1},
		{"line", `{service_name="s"} !~ "(?i)^` + "Ᲊ" + `$"`, 1},
		{"line-positive", `{service_name="s"} |~ "(?i)^` + "Ᲊ" + `$"`, 1},
		{"line-escaped", `{service_name="s"} !~ "(?i)^\\x{1C89}$"`, 1},
		{"portable-fold", `{service_name="s",level!~"(?i)INFO"}`, 1},
	} {
		for _, suffix := range []string{"", ` | trace_id="hit"`} {
			t.Run(tc.name+suffix, func(t *testing.T) {
				for _, dir := range []plan.Direction{plan.Forward, plan.Backward} {
					for _, src := range []plan.Source{env.src, ref} {
						got, err := eng.Query(t.Context(), src, plan.Params{
							Tenant: tenant.Default, Query: tc.query + suffix, Direction: dir, Limit: 1,
							Start: plantest.T0, End: plantest.T0.Add(10 * time.Minute), Step: time.Minute,
						})
						if err != nil {
							t.Fatal(err)
						}
						n := 0
						for _, s := range got.Streams {
							n += len(s.Entries)
						}
						if n != tc.rows {
							t.Errorf("%T %s: %d rows, want %d", src, dir, n, tc.rows)
						}
					}
				}
				at := plantest.T0.Add(10 * time.Minute)
				got, err := eng.Query(t.Context(), env.src, plan.Params{
					Tenant: tenant.Default, Query: "sum(count_over_time(" + tc.query + suffix + "[10m]))", Start: at, End: at,
				})
				if err != nil {
					t.Fatal(err)
				}
				if len(got.Vector) != 1 || got.Vector[0].V != float64(tc.rows) {
					t.Errorf("count = %v, want %d", got.Vector, tc.rows)
				}
			})
		}
	}
}
