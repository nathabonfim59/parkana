package query

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/plan/plantest"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func TestFiniteValues(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		want    []string // nil: not finite
	}{
		{"api", []string{"api"}},
		{"api|web|db", []string{"api", "db", "web"}},
		{"a|b|c", []string{"a", "b", "c"}}, // the parser makes this a class
		{"api-(v1|v2)", []string{"api-v1", "api-v2"}},
		{"checkout|check", []string{"check", "checkout"}},
		{`api\.eu|api\-us`, []string{"api-us", "api.eu"}},
		{`\Qa|b\E`, []string{"a|b"}},
		{"[ab][12]", []string{"a1", "a2", "b1", "b2"}},
		{"ação|日本", []string{"ação", "日本"}},
		{"", []string{""}},
		{"api|", []string{"", "api"}},
		{"a)(?:b", []string{"ab"}},

		{"a)|(b", nil}, // escapes the anchors: matches "ax" and "xb"
		{"(?i)api", nil},
		{"[Aa]pi", nil},
		{"api.*", nil},
		{"api?", nil},
		{"a{2}", nil},
		{"[a-z][a-z]", nil},
		{"^api$", nil},
		{`\bapi`, nil},
		{"a)(?m)(?:b", nil},
		{"\uFFFD", nil},        // also matches an invalid byte
		{"(?i)[\u1C89x]", nil}, // Go folds U+1C89, DuckDB does not
		{"(?i)[kx]", nil},      // folds to U+212A too
		{"(?i)[ax]", []string{"A", "X", "a", "x"}},
		{`\p{Ogham}`, nil},
		{"[\uFFFC-\uFFFE]", nil},
		{"(a|b|c|d)(a|b|c|d)(a|b|c|d)(a|b|c|d)", nil},
		{"[a-h][a-h]" + strings.Repeat("(x)", 500), nil}, // more work than it is worth
	} {
		got, ok := finiteValues(tc.pattern)
		slices.Sort(got)
		if ok != (tc.want != nil) || !slices.Equal(got, tc.want) {
			t.Errorf("finiteValues(%q) = %q, %v, want %q", tc.pattern, got, ok, tc.want)
		}
		m := plan.MustMatcher(plan.MatchRegexp, "l", tc.pattern)
		for _, v := range got {
			if !m.Matches(v) {
				t.Errorf("finiteValues(%q) holds %q, which the matcher rejects", tc.pattern, v)
			}
		}
	}
}

// FuzzFiniteValues checks the direction that matters for pruning: a value the
// matcher accepts is never missing from a finite set.
func FuzzFiniteValues(f *testing.F) {
	for _, p := range []string{"a|b", "a)|(b", "[ab]c?", "(?i)a", "a|", "\uFFFD", "(?s).", "a(?:b|)"} {
		f.Add(p, "a")
		f.Add(p, "\xff")
	}
	f.Fuzz(func(t *testing.T, pattern, value string) {
		m, err := plan.NewMatcher(plan.MatchRegexp, "l", pattern)
		if err != nil {
			return
		}
		if got, ok := finiteValues(pattern); ok && m.Matches(value) && !slices.Contains(got, value) {
			t.Fatalf("finiteValues(%q) = %q misses %q", pattern, got, value)
		}
	})
}

func TestDeriveStreams(t *testing.T) {
	eq := func(n, v string) plan.Matcher { return plan.MustMatcher(plan.MatchEqual, n, v) }
	re := func(n, v string) plan.Matcher { return plan.MustMatcher(plan.MatchRegexp, n, v) }
	for _, tc := range []struct {
		name string
		ms   []plan.Matcher
		want string // "-": open
	}{
		{"equality", []plan.Matcher{eq("service_name", "api")}, "api"},
		{"alternation", []plan.Matcher{re("service_name", "web|api")}, "api,web"},
		{"sanitize-collision", []plan.Matcher{re("service_name", `A\.b|a_b`)}, "a_b"},
		{"equality-wins", []plan.Matcher{re("service_name", "web|api"), eq("service_name", "api")}, "api"},
		{"second-regexp-finite", []plan.Matcher{re("service_name", ".+"), re("service_name", "a1|b2")}, "a1,b2"},
		{"mixed-empty", []plan.Matcher{re("service_name", "api|"), eq("job", "x")}, "-"},
		{"job-alone", []plan.Matcher{re("job", "x1|y2")}, "-"},
		{"job-after-empty", []plan.Matcher{re("service_name", ""), re("job", "x1|y2")}, "x1,y2"},
		{"all-empty", []plan.Matcher{eq("service_name", ""), eq("job", "")}, logs.DefaultStream},
		{"negated", []plan.Matcher{plan.MustMatcher(plan.MatchNotRegexp, "service_name", "a|b")}, "-"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := deriveStreams(defaultStreamLabels, tc.ms)
			s := strings.Join(got, ",")
			if !ok {
				s = "-"
			}
			if s != tc.want {
				t.Fatalf("deriveStreams = %s, want %s", s, tc.want)
			}
		})
	}
}

// TestMetaSeriesArmsPruneTogether checks that OR-combined selectors of one stream
// never prune a file for each other: each arm alone would drop the other's rows.
func TestMetaSeriesArmsPruneTogether(t *testing.T) {
	file := func(service, level string) plantest.File {
		return plantest.File{Tenant: tenant.Default, Stream: logs.SanitizeStream(service), Promoted: []string{"level", "service_name"}, Rows: []plan.Row{
			{TS: plantest.T0, Line: "x", Labels: logs.FromMap(map[string]string{"service_name": service, "level": level})},
		}}
	}
	// a.b and a_b share the stream a_b.
	files := []plantest.File{file("a.b", "info"), file("a_b", "warn"), file("other", "info")}
	env := newBackendEnv(t, backendFS, nil)
	for _, f := range files {
		if err := env.cat.AddFiles(t.Context(), storeIndexFixture(t, env.store, f, true, true)); err != nil {
			t.Fatal(err)
		}
	}
	m := plan.MustMatcher
	info := []plan.Matcher{m(plan.MatchEqual, "service_name", "a.b"), m(plan.MatchEqual, "level", "info")}
	for _, other := range [][]plan.Matcher{
		{m(plan.MatchEqual, "service_name", "a_b"), m(plan.MatchEqual, "level", "warn")},
		{m(plan.MatchEqual, "service_name", "a_b"), m(plan.MatchRegexp, "level", "warn|error")},
		{m(plan.MatchEqual, "service_name", "a_b"), m(plan.MatchNotEqual, "level", "info")},
		{m(plan.MatchEqual, "service_name", "a_b"), m(plan.MatchNotRegexp, "level", "info")},
	} {
		for _, groups := range [][][]plan.Matcher{{info, other}, {other, info}} {
			q := metaQuery{Tenant: tenant.Default, Start: plantest.T0.Add(-time.Hour), End: plantest.T0.Add(time.Hour), Groups: groups}
			before := scanCountsNow(t, env)
			series, err := metaSQLReader{src: env.src}.Series(t.Context(), q)
			if err != nil {
				t.Fatal(err)
			}
			if len(series) != 2 {
				t.Errorf("%v: %d series, want 2: %v", groups, len(series), series)
			}
			if d := scanCountsNow(t, env).delta(before); d.scanned != 2 {
				t.Errorf("%v: scanned %v files, want 2", groups, d.scanned)
			}
		}
	}
}

// BenchmarkFiniteValuesHostile pins the cost of a pattern built to copy every
// prefix again for every group.
func BenchmarkFiniteValuesHostile(b *testing.B) {
	pattern := "[a-h][a-h]" + strings.Repeat("(x)", 2000)
	b.ReportAllocs()
	for b.Loop() {
		finiteValues(pattern)
	}
}

// TestSourceSelectsStreamsByAlternation checks that only the named streams'
// files are read, with the same rows as the reference, when stream names
// collide after sanitizing and when a file falls back to job.
func TestSourceSelectsStreamsByAlternation(t *testing.T) {
	file := func(labels map[string]string) plantest.File {
		ls := logs.FromMap(labels)
		return plantest.File{Tenant: tenant.Default, Stream: ls.StreamName(defaultStreamLabels), Rows: []plan.Row{
			{TS: plantest.T0, Line: "x", Labels: ls},
		}}
	}
	files := []plantest.File{
		file(map[string]string{"service_name": "api"}),
		file(map[string]string{"service_name": "web"}),
		file(map[string]string{"service_name": "db"}),
		file(map[string]string{"service_name": "a.b"}),
		file(map[string]string{"service_name": "a_b"}),
		file(map[string]string{"job": "api"}),
	}
	env := newBackendEnv(t, backendFS, files)
	ref := plantest.Mem(files)
	for _, tc := range []struct {
		pattern string
		scanned float64
	}{
		{"web|db", 2},
		{"api|web", 3}, // job="api" lives in the api stream too
		{`a\.b|db`, 3}, // a.b and a_b share a stream
		{"nope|none", 0},
		{"web|", 6},
		{"w.b|db", 6},
	} {
		sel := plan.Selection{
			Tenant:   tenant.Default,
			Matchers: []plan.Matcher{plan.MustMatcher(plan.MatchRegexp, "service_name", tc.pattern)},
			From:     plantest.T0.Add(-time.Hour), Through: plantest.T0.Add(time.Hour),
		}
		before := scanCountsNow(t, env)
		assertSelectEqual(t, env.src, ref, sel)
		if d := scanCountsNow(t, env).delta(before); d.scanned != tc.scanned {
			t.Errorf("%q: scanned %v files, want %v", tc.pattern, d.scanned, tc.scanned)
		}
	}
}
