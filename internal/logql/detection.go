package logql

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

// DetectedField describes a sampled structured or parsed field.
type DetectedField struct {
	Label       string    `json:"label"`
	Type        string    `json:"type"`
	Cardinality int       `json:"cardinality"`
	Parsers     *[]string `json:"parsers"` // Drilldown checks for null on metadata.
	JSONPath    []string  `json:"jsonPath,omitempty"`
}

type fieldSample struct {
	parsers []string
	field   DetectedField
	seen    map[string]struct{}
}

type fieldCollector struct {
	name    string
	limit   int
	samples map[string]*fieldSample
	pairs   int
}

// DetectFields samples metadata and parsed labels from the output of a log
// query. A nonempty name requests unique suggestions for just that field.
func DetectFields(ctx context.Context, t tenant.ID, streams []plan.Stream, name string, limit int) ([]DetectedField, []string, error) {
	if err := t.Validate(); err != nil {
		return nil, nil, fmt.Errorf("logql: detect fields: %w", err)
	}
	c := fieldCollector{name: name, limit: limit, samples: make(map[string]*fieldSample)}
	for _, stream := range streams {
		for _, row := range stream.Entries {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if c.pairs >= 100000 || name != "" && c.pairs >= limit {
				break
			}
			for _, l := range row.Meta {
				c.add(l, "", nil)
			}
			e := &logEntry{line: row.Line, base: stream.Labels}
			parser := "logfmt"
			var paths map[string][]string
			if strings.HasPrefix(strings.TrimSpace(row.Line), "{") {
				paths = make(map[string][]string)
				sc := jsonScanner{src: row.Line, ctx: ctx, paths: paths}
				root, _ := sc.parseObject(sc.skipSpace(0), 0)
				err := sc.flattenJSON(e, &root, nil)
				if sc.canceled != nil {
					return nil, nil, sc.canceled
				}
				if err == nil {
					parser = "json"
				} else {
					paths = nil
					e = &logEntry{line: row.Line, base: stream.Labels}
				}
			}
			if parser == "logfmt" {
				new(logfmtParserStage).processPlain(e)
			}
			for _, ls := range []logs.Labels{row.Parsed, e.parsed} {
				for _, l := range ls {
					if l.Name != errorLabel && l.Name != errorDetailsLabel && l.Name != preserveErrorLabel {
						c.add(l, parser, paths[l.Name])
					}
				}
			}
		}
	}
	if name != "" {
		if f := c.samples[name]; f != nil {
			return nil, slices.Sorted(maps.Keys(f.seen)), nil
		}
		return nil, nil, nil
	}
	fields := make([]DetectedField, 0, len(c.samples))
	for _, k := range slices.Sorted(maps.Keys(c.samples)) {
		f := c.samples[k]
		f.field.Cardinality = len(f.seen)
		if len(f.parsers) > 0 {
			slices.Sort(f.parsers)
			f.field.Parsers = &f.parsers
		}
		fields = append(fields, f.field)
	}
	return fields, nil, nil
}

func (c *fieldCollector) add(l logs.Label, parser string, path []string) {
	if c.pairs >= 100000 || c.name != "" && (l.Name != c.name || c.pairs >= c.limit) {
		return
	}
	f := c.samples[l.Name]
	if f == nil {
		if len(c.samples) >= c.limit {
			return
		}
		f = &fieldSample{field: DetectedField{Label: l.Name}, seen: make(map[string]struct{})}
		c.samples[l.Name] = f
	}
	if parser != "" && !slices.Contains(f.parsers, parser) {
		f.parsers = append(f.parsers, parser)
	}
	if path != nil {
		f.field.JSONPath = path
	}
	f.field.Type = fieldType(l.Value)
	if c.name != "" && parser != "" && f.field.Type == "bytes" {
		n, _ := parseBytesField(l.Value)
		l.Value = compactBytes(n)
	}
	if _, ok := f.seen[l.Value]; !ok {
		f.seen[l.Value] = struct{}{}
		c.pairs++
	}
}

func fieldType(v string) string {
	if _, err := strconv.ParseInt(v, 10, 64); err == nil {
		return "int"
	}
	if _, err := strconv.ParseFloat(v, 64); err == nil {
		return "float"
	}
	if _, err := strconv.ParseBool(v); err == nil {
		return "boolean"
	}
	if _, err := time.ParseDuration(v); err == nil {
		return "duration"
	}
	if _, err := parseBytesField(v); err == nil {
		return "bytes"
	}
	return "string"
}

// compactBytes formats byte suggestions like Loki's humanize.Bytes with
// the space removed so they can be pasted into LogQL.
func compactBytes(n uint64) string {
	units := [...]string{"B", "kB", "MB", "GB", "TB", "PB", "EB"}
	x := float64(n)
	i := 0
	for x >= 1000 {
		x /= 1000
		i++
	}
	x = math.Floor(x*10+0.5) / 10
	if i > 0 && x < 10 {
		return strconv.FormatFloat(x, 'f', 1, 64) + units[i]
	}
	return strconv.FormatFloat(x, 'f', 0, 64) + units[i]
}

type fieldBudgetKey struct{}

// WithFieldSample bounds the retained payload of a backward field discovery
// query and rejects non-log expressions before executing them.
func WithFieldSample(ctx context.Context, maxBytes int) context.Context {
	return context.WithValue(ctx, fieldBudgetKey{}, maxBytes)
}

func sampleSize(labels logs.Labels, e plan.Entry) int {
	size := len(e.Line)
	for _, ls := range [...]logs.Labels{labels, e.Meta, e.Parsed} {
		for _, l := range ls {
			size += len(l.Name) + len(l.Value)
		}
	}
	return size
}
