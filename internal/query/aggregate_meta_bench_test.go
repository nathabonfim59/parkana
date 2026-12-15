package query

import (
	"context"
	"fmt"
	"iter"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/config"
	"github.com/nathabonfim59/parkana/internal/logql"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/objstore"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/plan/plantest"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

// allMetaOverrideSource forces every Aggregate call onto the pre-optimization
// IncludeMeta=true, MetaKeys=nil path so benchmarks compare before and after
// on the exact same DuckDB instance and Parquet files.
type allMetaOverrideSource struct {
	raw plan.Source
}

func (s allMetaOverrideSource) Select(ctx context.Context, sel plan.Selection) iter.Seq2[plan.Row, error] {
	return s.raw.Select(ctx, sel)
}

func (s allMetaOverrideSource) Aggregate(ctx context.Context, sel plan.Selection, agg plan.BucketAgg) iter.Seq2[plan.Bucket, error] {
	agg.IncludeMeta = true
	agg.MetaKeys = nil
	return s.raw.Aggregate(ctx, sel, agg)
}

func aggregateMetaFixture(b *testing.B) (*source, *logql.Engine, time.Time, int) {
	b.Helper()
	const services = 12
	rowsPerService := 10000
	if raw := os.Getenv("PARKANA_BENCH_ROWS_PER_SERVICE"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			b.Fatalf("invalid PARKANA_BENCH_ROWS_PER_SERVICE=%q", raw)
		}
		rowsPerService = n
	}

	base := plantest.T0
	levels := []string{"info", "info", "info", "warn", "error"}
	files := make([]plantest.File, services)
	step := time.Hour / time.Duration(rowsPerService)
	for s := range services {
		svc := fmt.Sprintf("svc-%02d", s)
		rows := make([]plan.Row, rowsPerService)
		for i := range rowsPerService {
			rows[i] = plan.Row{
				TS:     base.Add(time.Duration(i) * step),
				Labels: logs.FromMap(map[string]string{"service_name": svc, "level": levels[(i+s)%len(levels)]}),
				Meta:   logs.FromMap(map[string]string{"trace_id": fmt.Sprintf("tr-%02d-%07d", s, i)}),
				Line:   "request completed status=200",
			}
		}
		files[s] = plantest.File{
			Tenant:    tenant.Default,
			Stream:    svc,
			Promoted:  []string{"level"},
			Rows:      rows,
			NoSidecar: true,
		}
	}

	storeDir := b.TempDir()
	store, err := objstore.NewFS(storeDir)
	if err != nil {
		b.Fatal(err)
	}
	cat := catalog.NewMemory()
	b.Cleanup(func() { _ = cat.Close() })
	plantest.Load(b, store, cat, files)

	db, err := OpenDB(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	src := newSource(db, cat, fixtureResolver{dir: storeDir}, defaultStreamLabels)
	eng := logql.New(config.LogQL{MaxSeries: 500})
	return src, eng, base, services * rowsPerService
}

// BenchmarkDrilldownLevel compares the landing and service query with
// their indexed-level reference on the exact BenchmarkAggregateMetaKeys
// dataset. Set PARKANA_BENCH_ROWS_PER_SERVICE=200000 for the 2.4M-row gate.
func BenchmarkDrilldownLevel(b *testing.B) {
	src, eng, base, rows := aggregateMetaFixture(b)
	for _, target := range []struct {
		name, selector string
		services       int
	}{
		{"landing", `{service_name=~".+"}`, 12},
		{"service", `{service_name="svc-00"}`, 1},
	} {
		for _, hours := range []int{1, 24} {
			for _, key := range []string{"level", "detected_level"} {
				by := key
				if target.services > 1 {
					by = "service_name, " + by
				}
				end := base.Add(time.Hour)
				p := plan.Params{Tenant: tenant.Default, Query: fmt.Sprintf("sum(count_over_time(%s[60s])) by (%s)", target.selector, by), Start: end.Add(-time.Duration(hours) * time.Hour), End: end, Step: time.Minute}
				b.Run(fmt.Sprintf("rows=%d/%s/%dh/%s", rows, target.name, hours, key), func(b *testing.B) {
					check := func() {
						res, err := eng.Query(b.Context(), src, p)
						if err != nil {
							b.Fatal(err)
						}
						var total int
						for _, s := range res.Matrix {
							for _, pt := range s.Points {
								total += int(pt.V)
							}
						}
						if total != rows*target.services/12 {
							b.Fatalf("count=%d, want %d", total, rows*target.services/12)
						}
						b.ReportMetric(float64(len(res.Matrix)), "series")
					}
					check()
					b.ReportAllocs()
					for b.Loop() {
						check()
					}
				})
			}
		}
	}
}

// BenchmarkAggregateMetaKeys compares the LogQL Services query
// `sum by (service_name, level) (count_over_time({service_name=~".+"}[60s]))`
// over 12 services with a unique trace_id in every row's metadata: before
// (all-metadata grouping) versus after (MetaKeys projection). Set
// PARKANA_BENCH_ROWS_PER_SERVICE (default 10000; 200000 gives 2.4M rows) to
// vary the dataset size.
func BenchmarkAggregateMetaKeys(b *testing.B) {
	src, eng, base, totalRows := aggregateMetaFixture(b)
	const services = 12
	rowsPerService := totalRows / services
	queryText := `sum by (service_name, level) (count_over_time({service_name=~".+"}[60s]))`

	// Warm the object cache once before timing any arm.
	warmParams := plan.Params{
		Tenant: tenant.Default,
		Query:  queryText,
		Start:  base,
		End:    base.Add(time.Hour),
		Step:   time.Minute,
	}
	if _, err := eng.Query(b.Context(), src, warmParams); err != nil {
		b.Fatalf("warmup query: %v", err)
	}

	windows := []struct {
		name string
		span time.Duration
	}{
		{"10m", 10 * time.Minute},
		{"1h", time.Hour},
	}
	modes := []struct {
		name string
		src  plan.Source
	}{
		{"before_all_meta", allMetaOverrideSource{raw: src}},
		{"after_meta_keys", src},
	}

	for _, w := range windows {
		params := plan.Params{
			Tenant: tenant.Default,
			Query:  queryText,
			Start:  base,
			End:    base.Add(w.span),
			Step:   time.Minute,
		}
		for _, m := range modes {
			b.Run(fmt.Sprintf("rows=%d/%s/%s", services*rowsPerService, w.name, m.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					res, err := eng.Query(b.Context(), m.src, params)
					if err != nil {
						b.Fatal(err)
					}
					if len(res.Matrix) != services*3 {
						b.Fatalf("got %d series, want %d", len(res.Matrix), services*3)
					}
				}
			})
		}
	}
}
