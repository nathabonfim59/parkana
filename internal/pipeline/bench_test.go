package pipeline_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/pipeline"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

type benchProvider struct{ snap pipeline.Snapshot }

func (p benchProvider) Snapshot(context.Context, tenant.ID) (pipeline.Snapshot, error) {
	return p.snap, nil
}

func mustCompileBench(b *testing.B, def pipeline.Definition) *pipeline.Compiled {
	b.Helper()
	c, err := pipeline.Compile(def, pipeline.CompileOptions{
		StreamLabels: []string{"service_name", "job"},
	})
	if err != nil {
		b.Fatalf("Compile(%q): %v", def.Name, err)
	}
	return c
}

// BenchmarkPipelineApplyJSON measures a realistic ingest pipeline: redact a
// secret, parse JSON, rename a field, and promote level to a label.
func BenchmarkPipelineApplyJSON(b *testing.B) {
	c := mustCompileBench(b, pipeline.Definition{
		Name:     "api-json-ingest",
		Stage:    pipeline.StageIngest,
		Selector: "api",
		Steps: []pipeline.Step{
			{Type: pipeline.StepRedact, Pattern: `token=[a-zA-Z0-9]+`, Replace: new("token=***")},
			{Type: pipeline.StepParseJSON},
			{Type: pipeline.StepRename, From: "msg", To: "message"},
			{Type: pipeline.StepPromote, From: "level", To: "level"},
		},
	})
	in := pipeline.Entry{
		TS:     time.Date(2026, 11, 4, 13, 23, 15, 0, time.UTC),
		Line:   `{"level":"info","msg":"request complete","user":{"id":"u12345","role":"admin"},"status":200,"latency_ms":14,"auth":"token=abc123XYZ"}`,
		Labels: logs.New(logs.Label{Name: "service_name", Value: "api"}, logs.Label{Name: "env", Value: "prod"}),
		Meta:   logs.New(logs.Label{Name: "trace_id", Value: "0123456789abcdef"}),
	}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		_, outcome, err := c.Apply(ctx, "api", in)
		if err != nil || outcome != pipeline.OutcomeKeep {
			b.Fatalf("Apply: outcome=%v err=%v", outcome, err)
		}
	}
}

// BenchmarkPipelineApplyLogfmtExpr measures logfmt parsing plus conditional
// expr evaluation (when + drop_if).
func BenchmarkPipelineApplyLogfmtExpr(b *testing.B) {
	c := mustCompileBench(b, pipeline.Definition{
		Name:     "worker-logfmt-expr",
		Stage:    pipeline.StageIngest,
		Selector: "worker",
		Steps: []pipeline.Step{
			{Type: pipeline.StepParseLogfmt},
			{Type: pipeline.StepDropIf, Expr: `meta.level == "debug" && labels.env == "prod"`},
			{Type: pipeline.StepRename, From: "msg", To: "message", When: `meta.level == "info"`},
		},
	})
	in := pipeline.Entry{
		TS:     time.Date(2026, 11, 4, 13, 23, 15, 0, time.UTC),
		Line:   `ts=2026-11-04T13:23:15Z level=info msg="processed job cleanly" job_id=987654 duration_ms=12 status=ok`,
		Labels: logs.New(logs.Label{Name: "service_name", Value: "worker"}, logs.Label{Name: "env", Value: "prod"}),
	}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		_, outcome, err := c.Apply(ctx, "worker", in)
		if err != nil || outcome != pipeline.OutcomeKeep {
			b.Fatalf("Apply: outcome=%v err=%v", outcome, err)
		}
	}
}

// BenchmarkPipelineApplyRedact measures literal vs capture-template redaction.
func BenchmarkPipelineApplyRedact(b *testing.B) {
	cases := []struct {
		name    string
		pattern string
		replace string
	}{
		{name: "literal", pattern: `card=[0-9]{12,19}`, replace: "card=***"},
		{name: "capture", pattern: `(card=)[0-9]{12}([0-9]{4})`, replace: "${1}************$2"},
	}
	in := pipeline.Entry{
		TS:     time.Date(2026, 11, 4, 13, 23, 15, 0, time.UTC),
		Line:   `checkout failed for user=u42 card=4111111111111234 amount=99.50 backup card=5500000000005678`,
		Labels: logs.New(logs.Label{Name: "service_name", Value: "checkout"}),
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			c := mustCompileBench(b, pipeline.Definition{
				Name:     "redact-" + tc.name,
				Stage:    pipeline.StageIngest,
				Selector: "checkout",
				Steps: []pipeline.Step{
					{Type: pipeline.StepRedact, Pattern: tc.pattern, Replace: new(tc.replace)},
				},
			})
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				_, outcome, err := c.Apply(ctx, "checkout", in)
				if err != nil || outcome != pipeline.OutcomeKeep {
					b.Fatalf("Apply: outcome=%v err=%v", outcome, err)
				}
			}
		})
	}
}

// BenchmarkPipelineApplyRegexExtract measures regex_extract with named captures.
func BenchmarkPipelineApplyRegexExtract(b *testing.B) {
	c := mustCompileBench(b, pipeline.Definition{
		Name:     "nginx-extract",
		Stage:    pipeline.StageIngest,
		Selector: "api",
		Steps: []pipeline.Step{
			{Type: pipeline.StepRegexExtract, Pattern: `(?P<method>[A-Z]+) (?P<path>/[^ ]+) HTTP/1\.1" (?P<status>[0-9]{3}) (?P<bytes>[0-9]+)`},
		},
	})
	in := pipeline.Entry{
		TS:     time.Date(2026, 11, 4, 13, 23, 15, 0, time.UTC),
		Line:   `203.0.113.10 - - [04/Nov/2026:13:23:15 +0000] "GET /api/v1/orders/42 HTTP/1.1" 200 1842`,
		Labels: logs.New(logs.Label{Name: "service_name", Value: "api"}),
	}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		_, outcome, err := c.Apply(ctx, "api", in)
		if err != nil || outcome != pipeline.OutcomeKeep {
			b.Fatalf("Apply: outcome=%v err=%v", outcome, err)
		}
	}
}

// BenchmarkPipelineTransformBatch measures a 1250-entry PushRequest through
// NewTransform (matching parkbench's per-stream batch size).
func BenchmarkPipelineTransformBatch(b *testing.B) {
	const batchEntries = 1250
	entries := make([]logs.Entry, batchEntries)
	baseTS := time.Date(2026, 11, 4, 13, 23, 15, 0, time.UTC)
	for i := range batchEntries {
		entries[i] = logs.Entry{
			Timestamp: baseTS.Add(time.Duration(i) * time.Millisecond),
			Line:      fmt.Sprintf(`{"level":"info","msg":"handled request %d","user_id":"u%d","card":"card=4111111111111234"}`, i, i%100),
		}
	}
	req := &logs.PushRequest{
		Streams: []logs.Stream{{
			Labels:  logs.New(logs.Label{Name: "service_name", Value: "api"}, logs.Label{Name: "env", Value: "prod"}),
			Entries: entries,
		}},
	}
	cases := []struct {
		name  string
		steps []pipeline.Step
	}{
		{
			name: "redact_only",
			steps: []pipeline.Step{
				{Type: pipeline.StepRedact, Pattern: `card=[0-9]{12,19}`, Replace: new("card=***")},
			},
		},
		{
			name: "json_and_promote",
			steps: []pipeline.Step{
				{Type: pipeline.StepRedact, Pattern: `card=[0-9]{12,19}`, Replace: new("card=***")},
				{Type: pipeline.StepParseJSON},
				{Type: pipeline.StepPromote, From: "level", To: "level"},
			},
		},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			c := mustCompileBench(b, pipeline.Definition{
				Name:     "batch-" + tc.name,
				Stage:    pipeline.StageIngest,
				Selector: "api",
				Steps:    tc.steps,
			})
			snap, err := pipeline.NewFixedSnapshot(c)
			if err != nil {
				b.Fatal(err)
			}
			tf, err := pipeline.NewTransform(benchProvider{snap: snap}, []string{"service_name", "job"})
			if err != nil {
				b.Fatal(err)
			}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				out, err := tf(ctx, tenant.Default, req)
				if err != nil || out.Entries() != batchEntries {
					b.Fatalf("Transform: entries=%d err=%v", out.Entries(), err)
				}
			}
		})
	}
}

// BenchmarkPipelineReadSource measures read-stage Select and Aggregate over
// 2000 rows with a read pipeline active.
func BenchmarkPipelineReadSource(b *testing.B) {
	const numRows = 2000
	baseTS := time.Date(2026, 11, 4, 13, 23, 15, 0, time.UTC)
	rows := make([]plan.Row, numRows)
	lbls := logs.New(logs.Label{Name: "service_name", Value: "api"}, logs.Label{Name: "env", Value: "prod"})
	for i := range numRows {
		rows[i] = plan.Row{
			TS:     baseTS.Add(time.Duration(i) * time.Millisecond),
			Labels: lbls,
			Line:   fmt.Sprintf(`level=info msg="order processed" order_id=%d card=4111111111111234`, i),
		}
	}
	raw := plan.NewMemSource()
	raw.Add(tenant.Default, rows...)
	c := mustCompileBench(b, pipeline.Definition{
		Name:     "read-redact-parse",
		Stage:    pipeline.StageRead,
		Selector: "api",
		Steps: []pipeline.Step{
			{Type: pipeline.StepRedact, Pattern: `card=[0-9]{12,19}`, Replace: new("card=***")},
			{Type: pipeline.StepParseLogfmt},
		},
	})
	snap, err := pipeline.NewFixedSnapshot(c)
	if err != nil {
		b.Fatal(err)
	}
	src, err := pipeline.NewReadSource(raw, benchProvider{snap: snap}, []string{"service_name", "job"})
	if err != nil {
		b.Fatal(err)
	}
	sel := plan.Selection{
		Tenant:   tenant.Default,
		From:     baseTS,
		Through:  baseTS.Add(time.Hour),
		Matchers: []plan.Matcher{{Name: "service_name", Type: plan.MatchEqual, Value: "api"}},
	}
	b.Run("Select", func(b *testing.B) {
		ctx := b.Context()
		b.ReportAllocs()
		for b.Loop() {
			n := 0
			for _, err := range src.Select(ctx, sel) {
				if err != nil {
					b.Fatal(err)
				}
				n++
			}
			if n != numRows {
				b.Fatalf("got %d rows, want %d", n, numRows)
			}
		}
	})
	b.Run("Aggregate", func(b *testing.B) {
		ctx := b.Context()
		agg := plan.BucketAgg{Width: time.Second, Origin: baseTS}
		b.ReportAllocs()
		for b.Loop() {
			n := 0
			for _, err := range src.Aggregate(ctx, sel, agg) {
				if err != nil {
					b.Fatal(err)
				}
				n++
			}
			if n == 0 {
				b.Fatal("expected non-zero buckets")
			}
		}
	})
}
