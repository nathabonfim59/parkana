package query

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/logql"
	"github.com/nathabonfim59/parkana/internal/lokiapi"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/tenant"
	"github.com/nathabonfim59/parkana/internal/version"
)

const (
	maxDiscoveryResults = 1000
	maxDiscoveryFiles   = 128
	maxDiscoveryBytes   = 512 << 20
	maxDiscoveryPayload = 16 << 20
)

func (s *service) drilldownLimits(w http.ResponseWriter, _ *http.Request) {
	lokiapi.WriteJSON(w, http.StatusOK, map[string]any{
		"version":                  version.LokiCompat,
		"pattern_ingester_enabled": false,
		"limits": map[string]any{
			"discover_log_levels":         true,
			"log_level_fields":            logql.LogLevelFields(),
			"max_entries_limit_per_query": s.maxEntries,
			"max_query_series":            s.maxSeries,
			"query_timeout":               s.timeout.String(),
			"volume_enabled":              true,
			"metric_aggregation_enabled":  false,
			"pattern_persistence_enabled": false,
		},
	})
}

func disabledPatterns(w http.ResponseWriter, _ *http.Request) {
	lokiapi.Error(w, http.StatusNotFound, "query: pattern ingestion is disabled")
}

// discoveryBudget applies only to auto-completion and discovery. A missing
// object retry uses a fresh listing, with the same request-wide I/O budget.
type discoveryBudget struct {
	files int
	bytes int64
}
type discoveryKey struct{}

func (b *discoveryBudget) take(files []catalog.File) ([]catalog.File, error) {
	slices.SortFunc(files, func(a, c catalog.File) int {
		return cmp.Or(c.MaxTS.Compare(a.MaxTS), cmp.Compare(a.Key, c.Key))
	})
	for i, file := range files {
		if b.files >= maxDiscoveryFiles || file.Bytes > maxDiscoveryBytes-b.bytes && (b.files > 0 || file.Bytes > 2<<30) {
			if i == 0 {
				return nil, fmt.Errorf("query: discovery file budget exceeded: %w", plan.ErrLimit)
			}
			return files[:i], nil
		}
		b.files++
		b.bytes += file.Bytes
	}
	return files, nil
}

func (s *service) discover(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeMetaError(w, errMalformedForm(err))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	select {
	case s.discoverySlots <- struct{}{}:
		defer func() { <-s.discoverySlots }()
	case <-ctx.Done():
		writeMetaError(w, ctx.Err())
		return
	}
	ctx = context.WithValue(ctx, discoveryKey{}, new(discoveryBudget))
	start, end, err := parseBounds(r.Form, time.Now())
	if err != nil {
		writeMetaError(w, err)
		return
	}
	if end.Before(start) {
		writeMetaError(w, fmt.Errorf("query: end before start: %w", plan.ErrBadQuery))
		return
	}
	p := plan.Params{Tenant: tenant.From(ctx), Query: r.Form.Get("query"), Start: start, End: end, Direction: plan.Backward}
	var result any
	switch r.Pattern {
	case lokiapi.DetectedLabels, lokiapi.DetectedLabelsPost:
		result, err = s.detectLabels(ctx, p)
	default:
		result, err = s.detectFields(ctx, r, p)
	}
	if err != nil {
		writeMetaError(w, err)
		return
	}
	lokiapi.WriteJSON(w, http.StatusOK, result)
}

type detectedLabel struct {
	Label       string `json:"label"`
	Cardinality int64  `json:"cardinality"`
}

func (s *service) detectLabels(ctx context.Context, p plan.Params) (any, error) {
	arms, err := parseMetaQuerySelector(s.engine.ParseSelector, p.Query, false)
	if err != nil {
		return nil, err
	}
	q := metaQuery{Tenant: p.Tenant, Start: p.Start, End: p.End, Groups: arms}
	rows, err := (metaSQLReader{src: s.src}).open(ctx, q.discoveryWindow(), func(groups []fileGroup) selectQuery {
		c := compiler{}
		c.printf(`WITH labelsets AS (SELECT labels_json FROM (`)
		discoveryRelation(&c, arms, groups)
		c.printf(`)), entries AS (SELECT unnest(map_entries(%s)) AS kv FROM labelsets)
 SELECT kv.key AS name, approx_count_distinct(kv.value) AS cardinality FROM entries
 GROUP BY kv.key
 HAVING kv.key IN ('cluster','namespace','instance','pod')
 OR bool_and(kv.value IN ('0','1'))
 OR bool_or(try_cast(kv.value AS DOUBLE) IS NULL AND try_cast(kv.value AS UUID) IS NULL)
 ORDER BY name LIMIT %d`, metaLabelsMapSQL, maxDiscoveryResults)
		return selectQuery{sql: c.b.String(), args: c.args}
	})
	if err != nil {
		return nil, err
	}
	labels, err := rows.collectAll(func(rows *primedRows) (detectedLabel, error) {
		var l detectedLabel
		if err := rows.Scan(&l.Label, &l.Cardinality); err != nil {
			return l, fmt.Errorf("query: scan detected label: %w", err)
		}
		return l, nil
	})
	return map[string]any{"detectedLabels": labels}, err
}

func (s *service) detectFields(ctx context.Context, r *http.Request, p plan.Params) (any, error) {
	step, err := parseStep(r.Form.Get("step"), p.Start, p.End)
	if err != nil {
		return nil, err
	}
	if step < time.Millisecond || p.End.Sub(p.Start)/step > maxRangePoints {
		return nil, fmt.Errorf("query: invalid field detection step: %w", plan.ErrBadQuery)
	}
	p.Step = step.Truncate(time.Millisecond)
	p.Limit, err = parseLimit(r.Form.Get("line_limit"))
	if err != nil {
		return nil, err
	}
	if p.Limit > min(5000, s.maxEntries) {
		return nil, fmt.Errorf("query: line_limit exceeds maximum %d: %w", min(5000, s.maxEntries), plan.ErrLimit)
	}
	limit, err := parseLimit(cmp.Or(r.Form.Get("limit"), r.Form.Get("field_limit"), "1000"))
	if err != nil {
		return nil, err
	}
	if limit > maxDiscoveryResults {
		return nil, fmt.Errorf("query: limit exceeds maximum %d: %w", maxDiscoveryResults, plan.ErrLimit)
	}
	res, err := s.engine.Query(logql.WithFieldSample(ctx, maxDiscoveryPayload), s.logSrc, p)
	if err != nil {
		return nil, err
	}
	name := r.PathValue("name")
	fields, values, err := logql.DetectFields(ctx, p.Tenant, res.Streams, name, limit)
	if err != nil {
		return nil, err
	}
	response := map[string]any{}
	if name == "" {
		response["fields"] = fields
	} else {
		response["values"] = values
	}
	if len(fields)+len(values) > 0 {
		response["limit"] = limit
	}
	return response, nil
}
