package logql

import (
	"context"
	"iter"
	"slices"
	"strconv"
	"strings"

	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
)

const detectedLevel = "detected_level"
const severityNumber = "severity_number"

// LogLevelFields returns Loki's level keys in order of preference within a
// stream label set or a structured metadata set.
func LogLevelFields() []string {
	return []string{"level", "LEVEL", "Level", "log.level", "severity", "SEVERITY", "Severity", "SeverityText", "lvl", "LVL", "Lvl", "severity_text", "Severity_Text", "SEVERITY_TEXT"}
}

// keyedLevel returns the metadata to attach to an entry. A false result is
// the only case requiring the original line. Never modify a source slice.
func keyedLevel(labels, meta logs.Labels) (logs.Labels, bool) {
	if _, ok := labels.Get(detectedLevel); ok {
		return meta, true
	}
	if v, ok := meta.Get(detectedLevel); ok {
		level, _ := normalizeLevel(v)
		if level == v {
			return meta, true
		}
		return upsertLabel(slices.Clone(meta), detectedLevel, level), true
	}
	for _, fields := range []logs.Labels{labels, meta} {
		for _, name := range LogLevelFields() {
			if v, ok := fields.Get(name); ok {
				if v == "" {
					return meta, true
				}
				level, _ := normalizeLevel(v)
				return upsertLabel(slices.Clone(meta), detectedLevel, level), true
			}
		}
	}
	if v, _ := meta.Get(severityNumber); v != "" {
		return upsertLabel(slices.Clone(meta), detectedLevel, otlpLevel(v)), true
	}
	return meta, false
}

func normalizeLevel(v string) (string, bool) {
	switch strings.ToLower(v) {
	case "trace", "trc":
		return "trace", true
	case "debug", "dbg":
		return "debug", true
	case "info", "inf", "information":
		return "info", true
	case "warn", "wrn", "warning":
		return "warn", true
	case "error", "err":
		return "error", true
	case "critical":
		return "critical", true
	case "fatal":
		return "fatal", true
	}
	return v, false
}

func otlpLevel(v string) string {
	n, err := strconv.Atoi(v)
	switch {
	case err != nil:
		return "info"
	case n == 0 || n > 24:
		return "unknown"
	case n <= 4:
		return "trace"
	case n <= 8:
		return "debug"
	case n <= 12:
		return "info"
	case n <= 16:
		return "warn"
	case n <= 20:
		return "error"
	default:
		return "fatal"
	}
}

func lineLevel(ctx context.Context, line string) string {
	trimmed := strings.TrimSpace(line)
	var hint string
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		sc := jsonScanner{src: trimmed, ctx: ctx}
		obj, _ := sc.parseObject(0, 0)
		hint, _ = jsonLevelHint(obj, 2)
	} else if strings.Contains(line, "=") {
		d := logfmtDecoder{line: line}
		fields := LogLevelFields()
		for len(fields) > 0 && !d.eol() && d.scanKeyval() {
			for i, key := range fields {
				if strings.EqualFold(key, d.key) {
					hint = d.value
					fields = fields[:i]
					break
				}
			}
		}
	}
	if level, ok := normalizeLevel(hint); ok {
		return level
	}

	// Loki 3.7.9 accepts a colon after a level ("debug:") but not before
	// it ("misc:error"). The earliest bounded word wins.
	lower := strings.ToLower(line)
	for i := 0; i < len(lower); i++ {
		if i > 0 && !strings.ContainsRune(" \t\n[({\"=", rune(lower[i-1])) {
			continue
		}
		for _, word := range []string{"trace", "debug", "fatal", "critical", "error", "err", "warning", "warn", "info"} {
			if !strings.HasPrefix(lower[i:], word) {
				continue
			}
			end := i + len(word)
			if end == len(lower) || strings.ContainsRune(" \t\n[](){}:,!\"=", rune(lower[end])) {
				level, _ := normalizeLevel(word)
				return level
			}
		}
	}
	return "unknown"
}

func jsonLevelHint(obj jsonValue, depth int) (string, bool) {
	for _, m := range obj.obj {
		if m.value.kind == jsonString && slices.Contains(LogLevelFields(), m.key) {
			return m.value.str, true
		}
		if m.value.kind == jsonObject && depth > 1 {
			if v, ok := jsonLevelHint(m.value, depth-1); ok {
				return v, true
			}
		}
	}
	return "", false
}

// levelBuckets keeps high-cardinality metadata out of grouped histograms.
// Aggregate first by the raw keys. Only if a bucket has none of them do we
// need a second, filtered scan. Send individual inferred rows through the
// same projection and accumulation as the keyed buckets.
func levelBuckets(ctx context.Context, src plan.Source, sel plan.Selection, agg plan.BucketAgg) iter.Seq2[plan.Bucket, error] {
	keys := append(LogLevelFields(), detectedLevel, severityNumber)
	if !agg.IncludeMeta || len(agg.MetaKeys) > 0 {
		agg.IncludeMeta = true
		agg.MetaKeys = append(slices.Clone(agg.MetaKeys), keys...)
		slices.Sort(agg.MetaKeys)
		agg.MetaKeys = slices.Compact(agg.MetaKeys)
	}
	return func(yield func(plan.Bucket, error) bool) {
		needLines, shadowedSeverity := false, false
		for b, err := range src.Aggregate(ctx, sel, agg) {
			if err != nil {
				yield(plan.Bucket{}, err)
				return
			}
			meta, ok := keyedLevel(b.Labels, b.Meta)
			if !ok {
				needLines = true
				// EntryEqual sees a stream label before metadata, while OTLP
				// severity_number is read only from metadata.
				if v, _ := b.Labels.Get(severityNumber); v != "" {
					shadowedSeverity = true
				}
				continue
			}
			b.Meta = meta
			if !yield(b, nil) {
				return
			}
		}
		if !needLines || ctx.Err() != nil {
			return
		}
		sel.EntryEqual = slices.Clone(sel.EntryEqual)
		for _, name := range keys {
			if name == severityNumber && shadowedSeverity {
				continue
			}
			sel.EntryEqual = append(sel.EntryEqual, plan.EntryEqual{Name: name, Value: ""})
		}
		for r, err := range src.Select(ctx, sel) {
			if err != nil {
				yield(plan.Bucket{}, err)
				return
			}
			// Empty and absent labels compare equal in storage. Recheck to
			// avoid counting an explicit empty key twice.
			if _, ok := keyedLevel(r.Labels, r.Meta); ok {
				continue
			}
			meta, omitted := agg.ProjectMeta(r.Meta)
			meta = upsertLabel(slices.Clone(meta), detectedLevel, lineLevel(ctx, r.Line))
			if !yield(plan.Bucket{Start: agg.Start(r.TS), Labels: r.Labels, Meta: meta, HasOmittedMeta: omitted, Count: 1, Bytes: int64(len(r.Line))}, nil) {
				return
			}
		}
	}
}
