package query

import (
	"context"
	"iter"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/config"
	"github.com/nathabonfim59/parkana/internal/logql"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/plan/plantest"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

type levelProbe struct {
	plan.Source
	aggregates []plan.BucketAgg
	lines      []string
}

func (p *levelProbe) Aggregate(ctx context.Context, sel plan.Selection, agg plan.BucketAgg) iter.Seq2[plan.Bucket, error] {
	p.aggregates = append(p.aggregates, agg)
	return p.Source.Aggregate(ctx, sel, agg)
}

func (p *levelProbe) Select(ctx context.Context, sel plan.Selection) iter.Seq2[plan.Row, error] {
	return func(yield func(plan.Row, error) bool) {
		for r, err := range p.Source.Select(ctx, sel) {
			p.lines = append(p.lines, r.Line)
			if !yield(r, err) {
				return
			}
		}
	}
}

func TestDrilldownLevel(t *testing.T) {
	row := func(line string, meta map[string]string, labels ...string) plan.Row {
		r := metaRow(plantest.T0, line, append([]string{"service_name", "api"}, labels...)...)
		r.Meta = logs.FromMap(meta)
		return r
	}
	rows := []plan.Row{
		row("info", map[string]string{"level": "info"}, "level", "ERR"),
		row("warn", map[string]string{"level": "error", "trace_id": "1"}),
		row("warn", map[string]string{"level": "ERROR", "trace_id": "2"}),
		row("warn", map[string]string{"level": "ERROR", "trace_id": "2"}),
		row("warn", map[string]string{"severity_number": "17"}),
		row("warn", map[string]string{"detected_level": "DBG"}, "level", "err"),
		row("info", nil, "detected_level", "Original"),
		row("info", nil, "severity", "Custom"),
		row("warn", nil),
		row(`{"level":"WRN"}`, nil),
		row("error", nil),
	}
	files := []plantest.File{{Tenant: tenant.Default, Stream: "api", Promoted: []string{"level"}, Rows: rows}}
	env := openSourceEnv(t, files, defaultStreamLabels)
	mem := plan.NewMemSource()
	mem.Add(tenant.Default, rows...)
	engine := logql.New(config.LogQL{MaxSeries: 500})
	for _, src := range []plan.Source{mem, env.source} {
		for _, tc := range []struct {
			fn, stage string
			want      map[string]float64
			fast      bool
		}{
			{"count_over_time", "", map[string]float64{"error": 5, "debug": 1, "Original": 1, "Custom": 1, "warn": 2}, true},
			{"bytes_over_time", `| detected_level="error"`, map[string]float64{"error": 21}, true},
			{"count_over_time", `| detected_level=~"warn|debug" | drop __error__`, map[string]float64{"warn": 2, "debug": 1}, true},
			{"count_over_time", `| detected_level!="error" | keep detected_level`, map[string]float64{"warn": 2, "debug": 1, "Original": 1, "Custom": 1}, true},
			{"count_over_time", `| json | drop __error__`, map[string]float64{"error": 5, "debug": 1, "Original": 1, "Custom": 1, "warn": 2}, false},
			{"count_over_time", `| line_format "fatal" | detected_level="warn"`, map[string]float64{"warn": 2}, false},
		} {
			probe := &levelProbe{Source: src}
			q := `sum(` + tc.fn + `({service_name="api"} ` + tc.stage + ` [1m])) by (detected_level)`
			at := plantest.T0.Add(time.Second)
			res, err := engine.Query(t.Context(), probe, plan.Params{Tenant: tenant.Default, Query: q, Start: at, End: at})
			if err != nil {
				t.Fatalf("%T %s: %v", src, q, err)
			}
			got := make(map[string]float64)
			for _, sample := range res.Vector {
				level, _ := sample.Metric.Get("detected_level")
				got[level] = sample.Point.V
			}
			if !maps.Equal(got, tc.want) {
				t.Errorf("%T %s: %v, want %v", src, q, got, tc.want)
			}
			if tc.fast && (len(probe.aggregates) != 1 || !slices.Contains(probe.aggregates[0].MetaKeys, "severity_number") || slices.Contains(probe.aggregates[0].MetaKeys, "trace_id") || len(probe.lines) != 3) {
				t.Errorf("%T %s: aggregates=%+v, expected 3 unkeyed lines, got %v", src, q, probe.aggregates, probe.lines)
			}
		}
	}
}
