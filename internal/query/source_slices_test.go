package query

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/plan/plantest"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func sliceRow(ts time.Time, line string) plan.Row {
	return plan.Row{TS: ts, Line: line, Labels: logs.FromMap(map[string]string{"service_name": "s", "level": "info"})}
}

func sliceFileOf(rows ...plan.Row) plantest.File {
	return plantest.File{Tenant: tenant.Default, Stream: "s", Promoted: []string{"level"}, Rows: rows}
}

// assertLimited compares a limited Select of got with ref: the same timestamps
// in the same order, and only rows the unlimited result has, each at most
// once. Which rows of a tie survive the cut is unspecified.
func assertLimited(t *testing.T, got, ref plan.Source, sel plan.Selection) {
	t.Helper()
	g, err := collectRows(got.Select(t.Context(), sel))
	if err != nil {
		t.Fatalf("Select: %v", err)
	}
	w, err := collectRows(ref.Select(t.Context(), sel))
	if err != nil {
		t.Fatal(err)
	}
	if len(g) != len(w) {
		t.Fatalf("%s limit %d [%s, %s): got %d rows, want %d", sel.Direction, sel.Limit, sel.From, sel.Through, len(g), len(w))
	}
	all := sel
	all.Limit = 0
	full, err := collectRows(ref.Select(t.Context(), all))
	if err != nil {
		t.Fatal(err)
	}
	left := make(map[string]int)
	for _, r := range full {
		left[rowKey(r)]++
	}
	for i := range g {
		if !g[i].TS.Equal(w[i].TS) {
			t.Fatalf("%s limit %d: row %d at %s, want %s", sel.Direction, sel.Limit, i, g[i].TS, w[i].TS)
		}
		if left[rowKey(g[i])]--; left[rowKey(g[i])] < 0 {
			t.Fatalf("unexpected or repeated row %s", rowKey(g[i]))
		}
	}
}

// TestSelectLimitedMatchesReference compares limited queries with the
// reference over random files: overlapping, nested and touching spans, long
// gaps, late rows in old files, exact duplicates across files and across
// promoted and unpromoted schemas, crowded timestamps, and sub-µs bounds.
func TestSelectLimitedMatchesReference(t *testing.T) {
	for seed := range uint64(12) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			span := []time.Duration{3 * time.Minute, time.Hour, 24 * time.Hour, 7 * 24 * time.Hour}[seed%4]
			at := func() time.Time {
				d := time.Duration(rng.Int64N(int64(span)))
				if rng.IntN(3) == 0 {
					d = d.Truncate(time.Minute) // ties, and slice edges
				}
				return plantest.T0.Add(d).Truncate(time.Microsecond)
			}
			var files []plantest.File
			var seen []plan.Row
			for range 2 + rng.IntN(6) {
				var f plantest.File
				start := at()
				for i := range 1 + rng.IntN(40) {
					r := sliceRow(start.Add(time.Duration(rng.Int64N(int64(span/10)))).Truncate(time.Microsecond), fmt.Sprintf("line %d", i%7))
					switch rng.IntN(6) {
					case 0:
						r.TS = at()
					case 1:
						if len(seen) > 0 {
							r = seen[rng.IntN(len(seen))] // a collector's retry
						}
					case 2:
						r.TS = start
					}
					f.Rows = append(f.Rows, r)
				}
				seen = append(seen, f.Rows...)
				f.Tenant, f.Stream = tenant.Default, "s"
				if rng.IntN(2) == 0 {
					f.Promoted = []string{"level"}
				}
				slices.SortStableFunc(f.Rows, func(a, b plan.Row) int { return a.TS.Compare(b.TS) })
				files = append(files, f)
			}
			env := newBackendEnv(t, backendFS, files)
			ref := plantest.Mem(files)
			for range 25 {
				from := plantest.T0.Add(time.Duration(rng.Int64N(int64(span)) - int64(span/4)))
				sel := plan.Selection{
					Tenant:   tenant.Default,
					Matchers: []plan.Matcher{plan.MustMatcher(plan.MatchEqual, "service_name", "s")},
					From:     from, Through: from.Add(1 + time.Duration(rng.Int64N(int64(2*span)))),
					Direction: []plan.Direction{plan.Forward, plan.Backward}[rng.IntN(2)],
					Limit:     []int{1, 2, 5, 20, 1000}[rng.IntN(5)],
				}
				if rng.IntN(3) == 0 {
					f, err := plan.NewLineFilter(plan.LineContains, "line 3")
					if err != nil {
						t.Fatal(err)
					}
					sel.LineFilters = []plan.LineFilter{f}
				}
				assertLimited(t, env.src, ref, sel)
			}
			if n := env.res.liveLeases(); n != 0 {
				t.Errorf("%d leases still held", n)
			}
		})
	}
}

// hourlyFiles returns n files of one row a minute, one file an hour.
func hourlyFiles(n int) []plantest.File {
	files := make([]plantest.File, n)
	for h := range files {
		rows := make([]plan.Row, 60)
		for m := range rows {
			rows[m] = sliceRow(plantest.T0.Add(time.Duration(h)*time.Hour+time.Duration(m)*time.Minute), fmt.Sprintf("h%d m%d", h, m))
		}
		files[h] = sliceFileOf(rows...)
	}
	return files
}

func hourlySelection(hours, limit int, d plan.Direction) plan.Selection {
	return plan.Selection{
		Tenant:   tenant.Default,
		Matchers: []plan.Matcher{plan.MustMatcher(plan.MatchEqual, "service_name", "s")},
		From:     plantest.T0.Add(-30 * 24 * time.Hour), Through: plantest.T0.Add(time.Duration(hours)*time.Hour + 30*24*time.Hour),
		Direction: d, Limit: limit,
	}
}

// TestSelectLimitedStopsEarly checks that a full limit leaves the other files
// alone, from either end, that empty time around the data costs nothing, and
// that a file several slices read counts as scanned once.
func TestSelectLimitedStopsEarly(t *testing.T) {
	files := hourlyFiles(24)
	for _, d := range []plan.Direction{plan.Forward, plan.Backward} {
		for _, tc := range []struct {
			limit   int
			scanned float64
		}{{1, 1}, {5, 1}, {9, 1}, {2000, 24}} {
			t.Run(fmt.Sprintf("%s/%d", d, tc.limit), func(t *testing.T) {
				env := newBackendEnv(t, backendS3, files)
				before := scanCountsNow(t, env)
				assertLimited(t, env.src, plantest.Mem(files), hourlySelection(24, tc.limit, d))
				if got := scanCountsNow(t, env).delta(before).scanned; got != tc.scanned {
					t.Errorf("scanned %v files, want %v", got, tc.scanned)
				}
				if acquires, _ := env.res.counts(); float64(acquires) != tc.scanned {
					t.Errorf("acquired %d files, want %v", acquires, tc.scanned)
				}
				if n := env.res.liveLeases(); n != 0 {
					t.Errorf("%d leases still held", n)
				}
			})
		}
	}
}

// TestSelectLimitedRetriesLaterSlice deletes the object only a later slice
// needs, after the first slice already produced rows: the whole attempt runs
// again from a fresh listing, and no row of the first one is repeated.
func TestSelectLimitedRetriesLaterSlice(t *testing.T) {
	files := hourlyFiles(3)
	for _, replaced := range []bool{true, false} {
		t.Run(fmt.Sprintf("replaced=%v", replaced), func(t *testing.T) {
			env := newBackendEnv(t, backendFS, files)
			gone := env.files[0].Key
			env.res.hook = func() {
				if replaced {
					_, repl := storeFixture(t, env.store, files[0])
					if err := env.cat.Catalog.ReplaceFiles(t.Context(), tenant.Default, []string{gone}, []catalog.File{repl}); err != nil {
						t.Error(err)
					}
				}
				if err := env.store.Delete(t.Context(), gone); err != nil {
					t.Error(err)
				}
			}
			sel := hourlySelection(3, 170, plan.Backward)
			if replaced {
				assertLimited(t, env.src, plantest.Mem(files), sel)
			} else {
				rows, err := collectRows(env.src.Select(t.Context(), sel))
				if !errors.Is(err, fs.ErrNotExist) || len(rows) != 0 {
					t.Errorf("got %d rows and error %v, want none and fs.ErrNotExist", len(rows), err)
				}
			}
			if n := env.cat.listings(); n != 2 {
				t.Errorf("catalog listings = %d, want 2", n)
			}
			if n := env.res.liveLeases(); n != 0 {
				t.Errorf("%d leases still held", n)
			}
		})
	}
}

// TestSelectLimitedLargeRows checks that rows past the buffer budget are
// streamed instead, complete and once.
func TestSelectLimitedLargeRows(t *testing.T) {
	const n = 40
	rows := make([]plan.Row, n)
	for i := range rows {
		rows[i] = sliceRow(plantest.T0.Add(time.Duration(i)*time.Second), fmt.Sprint(i, strings.Repeat("x", 1<<20)))
	}
	files := []plantest.File{sliceFileOf(rows...)}
	env := newBackendEnv(t, backendFS, files)
	sel := hourlySelection(1, n, plan.Forward)
	buffered, stream, err := env.src.selectLimited(t.Context(), sel)
	if err != nil || buffered != nil || stream == nil {
		t.Fatalf("selectLimited = %d rows, stream %v, error %v; want only a stream", len(buffered), stream != nil, err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	assertLimited(t, env.src, plantest.Mem(files), sel)
	if n := env.res.liveLeases(); n != 0 {
		t.Errorf("%d leases still held", n)
	}
}

// TestSelectLimitedBudgetSharesRetry makes an object disappear, then the buffer
// overflow, then the object disappear again: falling back to streaming must not
// grant a second retry, and both failures are reported.
func TestSelectLimitedBudgetSharesRetry(t *testing.T) {
	rows := make([]plan.Row, 34)
	for i := range rows {
		rows[i] = sliceRow(plantest.T0.Add(time.Duration(i)*time.Second), fmt.Sprint(i, strings.Repeat("x", 1<<20)))
	}
	env := newBackendEnv(t, backendFS, []plantest.File{sliceFileOf(rows...)})
	calls := 0
	env.src.resolve = resolverFunc(func(ctx context.Context, tid tenant.ID, key string) (string, func(), error) {
		if calls++; calls == 1 || calls == 3 {
			return "", nil, fmt.Errorf("acquisition %d: %w", calls, fs.ErrNotExist)
		}
		return env.res.Acquire(ctx, tid, key)
	})
	got, err := collectRows(env.src.Select(t.Context(), hourlySelection(1, 40, plan.Forward)))
	if len(got) != 0 || !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "acquisition 1") || !strings.Contains(err.Error(), "acquisition 3") {
		t.Errorf("got %d rows and error %v, want none and both disappearances", len(got), err)
	}
	if calls != 3 {
		t.Errorf("%d acquisitions, want 3", calls)
	}
	if n := env.res.liveLeases(); n != 0 {
		t.Errorf("%d leases still held", n)
	}
}

// TestSelectLimitedCanceledWhileYielding cancels after the first row and keeps
// iterating: the next item is the cancellation, not another buffered row.
func TestSelectLimitedCanceledWhileYielding(t *testing.T) {
	env := newBackendEnv(t, backendFS, hourlyFiles(1))
	for _, limit := range []int{1, 10} { // 1: canceled after the last row
		ctx, cancel := context.WithCancel(t.Context())
		rows := 0
		var got error
		for _, err := range env.src.Select(ctx, hourlySelection(1, limit, plan.Forward)) {
			if err != nil {
				got = err
				continue
			}
			rows++
			cancel()
		}
		cancel()
		if rows != 1 || !errors.Is(got, context.Canceled) {
			t.Errorf("limit %d: %d rows and error %v after canceling at row 1, want 1 and context.Canceled", limit, rows, got)
		}
	}
	for range env.src.Select(t.Context(), hourlySelection(1, 10, plan.Forward)) {
		break // must not be called again
	}
}
