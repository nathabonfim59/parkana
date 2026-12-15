package query

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/config"
	"github.com/nathabonfim59/parkana/internal/logql"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/plan/plantest"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func TestDiscovery(t *testing.T) {
	deps := newTestDeps(t, func(c *config.Config) {
		c.Querier.Timeout = 30 * time.Second
		c.LogQL.MaxEntries = 5000
		c.LogQL.MaxSeries = 500
	})
	a := metaRow(plantest.T0, `{"user":{"id":23},"ok":true}`, "service_name", "api", "pod", "123", "id", "999", "flag", "0")
	a.Meta = logs.FromMap(map[string]string{"trace_id": "abc"})
	b := a
	b.Line = "user_id=45 elapsed=20ms"
	b.TS = b.TS.Add(time.Second)
	plantest.Load(t, deps.Store, deps.Catalog, []plantest.File{{Tenant: tenant.Default, Stream: "api", Rows: []plan.Row{a, b}, Promoted: []string{"pod"}}})
	newTestService(t, deps, logql.New(deps.Config.LogQL))
	base := url.Values{"start": {a.TS.Add(-time.Minute).Format(time.RFC3339)}, "end": {b.TS.Add(time.Minute).Format(time.RFC3339)}, "query": {`{service_name="api"}`}}
	for _, tc := range []struct {
		path  string
		extra string
		code  int
		want  string
	}{
		{"detected_labels", "", 200, `{"detectedLabels":[{"label":"flag","cardinality":1},{"label":"pod","cardinality":1},{"label":"service_name","cardinality":1}]}`},
		{"detected_labels", "query=", 200, `{"detectedLabels":[{"label":"flag","cardinality":1},{"label":"pod","cardinality":1},{"label":"service_name","cardinality":1}]}`},
		{"detected_fields", "", 200, `{"fields":[{"label":"detected_level","type":"string","cardinality":1,"parsers":null},{"label":"elapsed","type":"duration","cardinality":1,"parsers":["logfmt"]},{"label":"ok","type":"boolean","cardinality":1,"parsers":["json"],"jsonPath":["ok"]},{"label":"trace_id","type":"string","cardinality":1,"parsers":null},{"label":"user_id","type":"int","cardinality":2,"parsers":["json","logfmt"],"jsonPath":["user","id"]}],"limit":1000}`},
		{"detected_field/detected_level/values", "", 200, `{"values":["unknown"],"limit":1000}`},
		{"detected_field/user_id/values", "", 200, `{"values":["23","45"],"limit":1000}`},
		{"detected_field/user_id/values", "line_limit=1&field_limit=2", 200, `{"values":["45"],"limit":2}`},
		{"detected_field/user_id/values", "query=" + url.QueryEscape(`{service_name="api"} |= "ok"`), 200, `{"values":["23"],"limit":1000}`},
		{"detected_field/trace_id/values", "limit=1&field_limit=2", 200, `{"values":["abc"],"limit":1}`},
		{"detected_field/missing/values", "", 200, `{"values":[]}`},
		{"detected_fields", "query=" + url.QueryEscape(`{service_name="other"}`), 200, `{"fields":[]}`},
		{"detected_labels", "query=" + url.QueryEscape(`{service_name="other"}`), 200, `{"detectedLabels":[]}`},
		{"detected_fields", "limit=0", 400, ""},
		{"detected_fields", "line_limit=5001", 400, ""},
		{"detected_fields", "limit=1001", 400, ""},
		{"detected_fields", "step=0.0001", 400, ""},
		{"detected_fields", "step=1ms", 400, ""},
		{"detected_fields", "query=1", 400, ""},
		{"detected_labels", "end=1", 400, ""},
		{"patterns", "", 404, ""},
	} {
		t.Run(tc.path+"/"+tc.extra, func(t *testing.T) {
			form := base.Clone()
			extra, err := url.ParseQuery(tc.extra)
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range extra {
				form[k] = v
			}
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				target := "/loki/api/v1/" + tc.path
				body := ""
				if method == http.MethodGet {
					target += "?" + form.Encode()
				} else {
					body = form.Encode()
				}
				req := httptest.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				w := httptest.NewRecorder()
				deps.HTTP.Handler().ServeHTTP(w, req)
				if w.Code != tc.code {
					t.Fatalf("%s status %d, want %d: %s", method, w.Code, tc.code, w.Body)
				}
				if tc.want != "" {
					var want, got any
					if err := json.Unmarshal([]byte(tc.want), &want); err != nil {
						t.Fatal(err)
					}
					if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(want, got) {
						t.Fatalf("%s got %s, want %s", method, w.Body, tc.want)
					}
				}
			}
		})
	}
	w := httptest.NewRecorder()
	deps.HTTP.Handler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/loki/api/v1/drilldown-limits", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"discover_log_levels":true`) || !strings.Contains(w.Body.String(), `"pattern_ingester_enabled":false`) || !strings.Contains(w.Body.String(), `"volume_enabled":true`) {
		t.Fatalf("limits: %s", w.Body)
	}
}

func TestDiscoveryBudget(t *testing.T) {
	b := new(discoveryBudget)
	files, err := b.take([]catalog.File{{Key: "old", Bytes: 1}, {Key: "new", Bytes: 1 << 30, MaxTS: plantest.T0}})
	if err != nil || len(files) != 1 || files[0].Key != "new" {
		t.Fatalf("large file allowance: %v %v", files, err)
	}
	if _, err := b.take(files); !errors.Is(err, plan.ErrLimit) {
		t.Fatalf("retry: %v", err)
	}
	if files, err := new(discoveryBudget).take(make([]catalog.File, maxDiscoveryFiles+1)); err != nil || len(files) != maxDiscoveryFiles {
		t.Fatalf("file limit: %d %v", len(files), err)
	}
}
