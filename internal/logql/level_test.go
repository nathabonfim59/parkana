package logql

import (
	"slices"
	"testing"

	"github.com/nathabonfim59/parkana/internal/config"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func TestLevelInference(t *testing.T) {
	for line, want := range map[string]string{
		"misc:error": "unknown", "terror errant": "unknown", "DEBUG: fatal": "debug",
		"[WARNING] info": "warn", "{err}": "error", "(critical)": "critical", "fatal!": "fatal",
		"trace, debug": "trace", "INFO": "info", "msg=error lvl=DBG level=WRN": "warn",
		`{"message":"error","nested":{"SeverityText":"TRC"}}`: "trace",
		`{"nested":{"inner":{"level":"TRC"}}}`:                "unknown",
		`{"level":2,"message":"INFO"}`:                        "info",
		"level=unrecognized":                                  "unknown",
	} {
		if got := lineLevel(t.Context(), line); got != want {
			t.Errorf("line %q got %q, want %q", line, got, want)
		}
	}
	for n, want := range map[string]string{"0": "unknown", "-1": "trace", "1": "trace", "4": "trace", "5": "debug", "9": "info", "13": "warn", "17": "error", "21": "fatal", "24": "fatal", "25": "unknown", "invalid": "info"} {
		if got := otlpLevel(n); got != want {
			t.Errorf("severity %q got %q, want %q", n, got, want)
		}
	}
	for _, name := range LogLevelFields() {
		meta := logs.FromMap(map[string]string{name: "Information", severityNumber: "21"})
		got, ok := keyedLevel(nil, meta)
		if v, _ := got.Get(detectedLevel); !ok || v != "info" {
			t.Errorf("%s: %v", name, got)
		}
	}
}

func TestLevelReferences(t *testing.T) {
	engine := New(config.LogQL{})
	row := plan.Row{Labels: logs.FromMap(map[string]string{"service_name": "api", "level": "WARN"}), Line: "detected_level error", Meta: logs.FromMap(map[string]string{"severity": "info"})}
	orig := slices.Clone(row.Meta)
	for _, tc := range []struct {
		stage, want    string
		kept, detected bool
	}{
		{`|= "detected_level"`, row.Line, true, false},
		{`| line_format "literal .detected_level"`, "literal .detected_level", true, false},
		{`| line_format "{{if .detected_level}}{{.detected_level}}{{end}}"`, "warn", true, true},
		{`| label_format level2=detected_level | line_format "{{.level2}}"`, "warn", true, false},
		{`| keep detected_level`, row.Line, true, true},
		{`| detected_level="warn"`, row.Line, true, true},
		{`| detected_level!="warn"`, "", false, false},
		{`| detected_level=~"warn|info"`, row.Line, true, true},
		{`| detected_level!~"warn|info"`, "", false, false},
		{`| detected_level="error" or detected_level="warn"`, row.Line, true, true},
	} {
		c, err := engine.CompileLogQuery(`{service_name="api"} ` + tc.stage)
		if err != nil {
			t.Fatal(err)
		}
		_, entry, keep, err := c.Process(t.Context(), tenant.Default, row)
		_, detected := entry.Meta.Get(detectedLevel)
		if err != nil || keep != tc.kept || entry.Line != tc.want || detected != tc.detected || len(c.entryEqual) > 0 {
			t.Errorf("%s: entry=%+v kept=%v pushed=%v err=%v", tc.stage, entry, keep, c.entryEqual, err)
		}
		if !slices.Equal(row.Meta, orig) {
			t.Fatal("mutated source metadata")
		}
	}
}
