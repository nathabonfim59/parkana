package logql

import (
	"slices"
	"testing"

	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func TestDetectFields(t *testing.T) {
	for value, want := range map[string]string{"1": "int", "1.5": "float", "true": "boolean", "1m": "duration", "128KiB": "bytes", "no": "string"} {
		if got := fieldType(value); got != want {
			t.Errorf("fieldType(%q)=%s, want %s", value, got, want)
		}
	}
	streams := []plan.Stream{{Labels: logs.FromMap(map[string]string{"name": "index"}), Entries: []plan.Entry{
		{Line: `{"a_b":{"name":"test"},"size":"1KiB","name":"line"}`, Parsed: logs.FromMap(map[string]string{"__error__": "ignored"})},
		{Line: "size=1KiB name=other"},
	}}}
	for key, want := range map[string][]string{"name_extracted": {"line", "other"}, "a_b_name": {"test"}, "size": {"1.0kB"}, "__error__": nil} {
		_, values, err := DetectFields(t.Context(), tenant.Default, streams, key, 100)
		if err != nil || !slices.Equal(values, want) {
			t.Errorf("%s values=%v err=%v, want %v", key, values, err, want)
		}
	}
	fields, _, err := DetectFields(t.Context(), tenant.Default, streams, "", 100)
	if err != nil || len(fields) != 3 || !slices.Equal(fields[0].JSONPath, []string{"a_b", "name"}) {
		t.Fatalf("fields=%+v, err=%v", fields, err)
	}
}
