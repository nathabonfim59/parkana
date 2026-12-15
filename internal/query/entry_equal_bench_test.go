package query

import (
	"fmt"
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

// BenchmarkEntryEqual compares LogQL exact metadata equality queries
// (`{service_name=~".+"} | trace_id="..."`) over 12 services with a unique
// trace_id per row: before (forced Go-side filter via a leading no-op
// special-label barrier `| __never__=""`) versus after (pushed EntryEqual in
// DuckDB). It benchmarks both an existing trace_id (hit across 3 services) and
// a missing trace_id (miss), asserting the exact entry count on every run.
// Set PARKANA_BENCH_ROWS_PER_SERVICE (default 10000; 200000 gives 2.4M rows)
// to vary the dataset size.
func BenchmarkEntryEqual(b *testing.B) {
	const services = 12
	rowsPerService := 10000
	if raw := os.Getenv("PARKANA_BENCH_ROWS_PER_SERVICE"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			b.Fatalf("invalid PARKANA_BENCH_ROWS_PER_SERVICE=%q", raw)
		}
		rowsPerService = n
	}

	const (
		hitTraceID  = "tr-real-cross-service-hit"
		missTraceID = "tr-absent-never-stored-9999"
	)

	base := plantest.T0
	levels := []string{"info", "info", "info", "warn", "error"}
	files := make([]plantest.File, services)
	step := time.Hour / time.Duration(rowsPerService)
	hitIdx := rowsPerService / 2
	for s := range services {
		svc := fmt.Sprintf("svc-%02d", s)
		rows := make([]plan.Row, rowsPerService)
		for i := range rowsPerService {
			tid := fmt.Sprintf("tr-%02d-%07d", s, i)
			if i == hitIdx && s < 3 {
				tid = hitTraceID
			}
			rows[i] = plan.Row{
				TS:     base.Add(time.Duration(i) * step),
				Labels: logs.FromMap(map[string]string{"service_name": svc, "level": levels[(i+s)%len(levels)]}),
				Meta:   logs.FromMap(map[string]string{"trace_id": tid}),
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
	eng := logql.New(config.LogQL{MaxEntries: 1000})

	// Warm the Parquet files and DuckDB pool once before timing any arm.
	warmParams := plan.Params{
		Tenant:    tenant.Default,
		Query:     fmt.Sprintf(`{service_name=~".+"} | trace_id=%q`, hitTraceID),
		Start:     base,
		End:       base.Add(time.Hour),
		Step:      time.Minute,
		Limit:     100,
		Direction: plan.Backward,
	}
	if _, err := eng.Query(b.Context(), src, warmParams); err != nil {
		b.Fatalf("warmup query: %v", err)
	}

	cases := []struct {
		name      string
		traceID   string
		wantCount int
	}{
		{"hit", hitTraceID, 3},
		{"miss", missTraceID, 0},
	}
	modes := []struct {
		name   string
		prefix string
	}{
		{"before_go_filter", `{service_name=~".+"} | __never__="" | trace_id=%q`},
		{"after_entry_equal", `{service_name=~".+"} | trace_id=%q`},
	}

	for _, tc := range cases {
		for _, m := range modes {
			params := plan.Params{
				Tenant:    tenant.Default,
				Query:     fmt.Sprintf(m.prefix, tc.traceID),
				Start:     base,
				End:       base.Add(time.Hour),
				Step:      time.Minute,
				Limit:     100,
				Direction: plan.Backward,
			}
			b.Run(fmt.Sprintf("rows=%d/%s/%s", services*rowsPerService, tc.name, m.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					res, err := eng.Query(b.Context(), src, params)
					if err != nil {
						b.Fatal(err)
					}
					got := 0
					for _, s := range res.Streams {
						got += len(s.Entries)
					}
					if got != tc.wantCount {
						b.Fatalf("got %d entries, want %d", got, tc.wantCount)
					}
				}
			})
		}
	}
}
