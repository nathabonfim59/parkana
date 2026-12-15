// Early stop for limited log queries: the range is read in time slices from
// the end the limit counts from, until the limit is full.

package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/logs"
	"github.com/nathabonfim59/parkana/internal/plan"
)

const (
	// firstSlice is the length of the first time slice a limited query reads.
	firstSlice = time.Minute
	// sliceGrowth multiplies the slice length after a slice that did not fill
	// the limit, and emptySliceGrowth after one without any row: every
	// statement reads the row groups at its edges again, which only pays off
	// while the limit is likely to fill soon. A query that matches nothing
	// runs two statements over an hour and four over a week.
	sliceGrowth      = 8
	emptySliceGrowth = 64
	// maxSliceBytes bounds the rows a limited query buffers.
	maxSliceBytes = 32 << 20
)

// errSliceBudget reports that a limited query's rows outgrew maxSliceBytes.
var errSliceBudget = errors.New("query: limited rows exceed the buffer budget")

// selectLimited returns the rows of sel, which has a Limit, without reading the
// whole range when a part of it fills the limit.
//
// The slices are adjacent, disjoint half-open intervals of whole microseconds
// that together cover the range, and every slice reads all files that overlap
// it. Rows with equal timestamps, and so all duplicates of a row, therefore
// share one slice, where the same DISTINCT, ORDER BY and LIMIT as for an
// unsliced query apply; concatenating the slices gives the unsliced result.
//
// The rows are buffered until the last slice is done. That keeps the retry
// boundary of openRows: a disappeared object in any slice repeats the whole
// attempt, once, from a fresh listing, and no row is ever yielded twice. An
// attempt whose rows outgrow the buffer drops them and runs the unsliced
// statement instead, still as the same attempt. Then, and only then, the
// result is stream, which the caller must close, and not rows.
func (s *source) selectLimited(ctx context.Context, sel plan.Selection) (rows []plan.Row, stream *primedRows, err error) {
	stream, err = retryDisappeared(ctx, func() (*primedRows, error) {
		var err error
		rows, err = s.attemptSlices(ctx, sel)
		if !errors.Is(err, errSliceBudget) {
			return nil, err
		}
		return s.attemptRows(ctx, sel, [][]plan.Matcher{sel.Matchers}, func(groups []fileGroup) selectQuery {
			return selectSQL(sel, groups)
		})
	})
	if err != nil {
		return nil, nil, err
	}
	return rows, stream, nil
}

// attemptSlices runs one whole attempt of selectLimited. Files are pruned by
// their sidecars and leased only when a slice first needs them, and their
// leases end with the last slice that overlaps them.
func (s *source) attemptSlices(ctx context.Context, sel plan.Selection) ([]plan.Row, error) {
	files, err := s.listObjects(ctx, sel, [][]plan.Matcher{sel.Matchers})
	if err != nil {
		return nil, err
	}
	in := sliceInputs{src: s, sel: sel, files: make([]sliceFile, len(files))}
	defer in.releaseAll()
	for i, f := range files {
		in.files[i] = sliceFile{File: f, min: f.MinTS.UnixMicro(), max: f.MaxTS.UnixMicro()}
	}

	var rows []plan.Row
	size := 0
	from, through := ceilMicro(sel.From), ceilMicro(sel.Through)
	for width := firstSlice.Microseconds(); ; {
		lo, hi, ok := in.nextSlice(from, through, width)
		if !ok {
			return rows, nil
		}
		part := sel
		part.From, part.Through = time.UnixMicro(lo), time.UnixMicro(hi)
		before := len(rows)
		part.Limit = sel.Limit - before
		if rows, size, err = in.read(ctx, part, lo, hi, rows, size); err != nil {
			return nil, err
		}
		if len(rows) >= sel.Limit {
			return rows, nil
		}
		if sel.Direction == plan.Backward {
			through = lo
		} else {
			from = hi
		}
		in.releaseOutside(from, through)
		if len(rows) == before {
			width *= emptySliceGrowth
		} else {
			width *= sliceGrowth
		}
	}
}

// sliceFile is one listed file and its state within an attempt.
type sliceFile struct {
	catalog.File
	min, max int64 // MinTS and MaxTS in µs, inclusive

	checked bool   // its sidecar was consulted
	pruned  bool   // its sidecar proved that no row matches
	path    string // local path while leased
	release func() // ends the lease; nil when not leased
}

// overlaps reports whether the file can hold rows in [lo, hi).
func (f *sliceFile) overlaps(lo, hi int64) bool { return f.min < hi && f.max >= lo }

// sliceInputs holds the files of one attempt across its slices.
type sliceInputs struct {
	src   *source
	sel   plan.Selection
	files []sliceFile
}

// nextSlice returns the next slice [lo, hi) of the unread range
// [from, through): width µs long, counted from the first possible row in the
// direction of the query, so stretches no file covers cost nothing. What would
// be left over is added when it is no longer than the slice itself. ok is
// false when no remaining file overlaps the range.
func (in *sliceInputs) nextSlice(from, through, width int64) (lo, hi int64, ok bool) {
	lo, hi = math.MaxInt64, math.MinInt64
	for i := range in.files {
		if f := &in.files[i]; !f.pruned && from < through && f.overlaps(from, through) {
			lo, hi = min(lo, f.min), max(hi, f.max+1)
			ok = true
		}
	}
	if !ok {
		return 0, 0, false
	}
	lo, hi = max(lo, from), min(hi, through)
	if hi-lo > 2*width {
		if in.sel.Direction == plan.Backward {
			lo = hi - width
		} else {
			hi = lo + width
		}
	}
	return lo, hi, true
}

// read appends the rows of part, the query limited to the slice [lo, hi), to
// rows and adds their approximate size to size.
func (in *sliceInputs) read(ctx context.Context, part plan.Selection, lo, hi int64, rows []plan.Row, size int) ([]plan.Row, int, error) {
	files, paths, err := in.acquire(ctx, lo, hi)
	if err != nil || len(files) == 0 {
		return rows, size, err
	}
	q := selectSQL(part, groupFiles(files, paths))
	// The leases belong to in, not to the statement: the next slice may
	// read the same files.
	res, err := in.src.primeRows(ctx, q, files, paths, func() {})
	if err != nil || res == nil {
		return rows, size, err
	}
	defer res.Close()
	for res.Next() {
		r, err := scanRow(res)
		if err != nil {
			return nil, 0, err
		}
		if size += rowSize(r); size > maxSliceBytes {
			return nil, 0, errSliceBudget
		}
		rows = append(rows, r)
	}
	if err := errors.Join(res.Err(), res.Close()); err != nil {
		return nil, 0, fmt.Errorf("query: select: %w", err)
	}
	return rows, size, nil
}

// acquire returns the files that overlap [lo, hi) and their local paths, after
// pruning and leasing the ones no earlier slice needed. Those newly leased
// files are what counts as scanned: a later slice reads another part of the
// same file.
func (in *sliceInputs) acquire(ctx context.Context, lo, hi int64) ([]catalog.File, []string, error) {
	var unchecked []catalog.File
	for i := range in.files {
		if f := &in.files[i]; !f.checked && f.overlaps(lo, hi) {
			unchecked = append(unchecked, f.File)
		}
	}
	kept := make(map[string]bool, len(unchecked))
	for _, f := range in.src.pruneIndex(ctx, in.sel, unchecked) {
		kept[f.Key] = true
	}

	var slice, missing []*sliceFile
	var fetch []catalog.File
	for i := range in.files {
		f := &in.files[i]
		if !f.overlaps(lo, hi) {
			continue
		}
		if !f.checked {
			f.checked, f.pruned = true, !kept[f.Key]
		}
		if f.pruned {
			continue
		}
		slice = append(slice, f)
		if f.release == nil {
			missing = append(missing, f)
			fetch = append(fetch, f.File)
		}
	}
	leases, err := acquireAll(ctx, in.src.resolve, in.sel.Tenant, fetch, in.src.parallel)
	if err != nil {
		if key, ok := disappearedObject(ctx, err, fetch, nil); ok {
			return nil, nil, disappearedError(key, err)
		}
		return nil, nil, err
	}
	for i, l := range leases {
		missing[i].path, missing[i].release = l.path, l.release
	}
	in.src.countScan(fetch)
	files := make([]catalog.File, len(slice))
	paths := make([]string, len(slice))
	for i, f := range slice {
		files[i], paths[i] = f.File, f.path
	}
	return files, paths, nil
}

// releaseOutside ends the leases of files without rows in [from, through).
func (in *sliceInputs) releaseOutside(from, through int64) {
	for i := range in.files {
		if f := &in.files[i]; f.release != nil && !f.overlaps(from, through) {
			f.release()
			f.release = nil
		}
	}
}

// releaseAll ends every lease still held.
func (in *sliceInputs) releaseAll() {
	for i := range in.files {
		if f := &in.files[i]; f.release != nil {
			f.release()
			f.release = nil
		}
	}
}

// rowSize approximates the memory a buffered row holds: its strings, and a
// fixed amount for every header around them.
func rowSize(r plan.Row) int {
	const header = 32
	n := 4*header + len(r.Line)
	for _, ls := range [...]logs.Labels{r.Labels, r.Meta} {
		for _, l := range ls {
			n += header + len(l.Name) + len(l.Value)
		}
	}
	return n
}
