// Leasing many objects at once: remote stores answer each request slowly, so a
// statement's files are fetched side by side, within a fixed limit.

package query

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

// maxParallelFetches caps the downloads one object cache runs at a time, over
// all queries, and the files one query waits for at a time.
const maxParallelFetches = 8

// lease is a usable local path and the function that ends its use.
type lease struct {
	path    string
	release func()
}

// acquireAll leases every object in files for t, up to parallel at a time, and
// returns the leases in files order. When one fails it starts no more, waits
// for those under way, releases all it got and returns the failure, which names
// the object's key.
func acquireAll(ctx context.Context, r fileResolver, t tenant.ID, files []catalog.File, parallel int) ([]lease, error) {
	leases := make([]lease, len(files))
	errs := make([]error, len(files))
	batch, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	work := func() {
		for batch.Err() == nil {
			i := int(next.Add(1)) - 1
			if i >= len(files) {
				return
			}
			p, release, err := r.Acquire(batch, t, files[i].Key)
			if err != nil {
				errs[i] = fmt.Errorf("query: acquire %s: %w", files[i].Key, err)
				cancel(errs[i])
				return
			}
			leases[i] = lease{path: p, release: release}
		}
	}
	if workers := min(parallel, len(files)); workers > 1 {
		var wg sync.WaitGroup
		for range workers {
			wg.Go(work)
		}
		wg.Wait()
	} else {
		work()
	}
	if batch.Err() == nil {
		return leases, nil
	}
	for _, l := range leases {
		if l.release != nil {
			l.release()
		}
	}
	return nil, acquireFailure(ctx, context.Cause(batch), errs)
}

// acquireFailure reduces the failures of one batch, of which first came first,
// to the error its caller classifies. Files that fail only because the batch
// was stopped are not failures of their own. Several missing objects are one
// event, a compaction that replaced them together, so the first stands for all
// and the attempt can be retried; next to any other failure they are not
// reported, so that failure decides.
func acquireFailure(ctx context.Context, first error, errs []error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("query: acquire: %w", ctx.Err())
	}
	var other []error
	for _, err := range errs {
		switch {
		case err == nil, err != first && onlyCanceled(err):
		case errors.Is(err, fs.ErrNotExist) && singleFailure(err):
		default:
			other = append(other, err)
		}
	}
	switch len(other) {
	case 0:
		return first
	case 1:
		return other[0]
	}
	return errors.Join(other...)
}

// onlyCanceled reports whether err says nothing but that work was canceled. A
// failure joined to a cancellation is a failure of its own.
func onlyCanceled(err error) bool {
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		causes := u.Unwrap()
		return len(causes) > 0 && !slices.ContainsFunc(causes, func(e error) bool { return !onlyCanceled(e) })
	case interface{ Unwrap() error }:
		return onlyCanceled(u.Unwrap())
	}
	return err == context.Canceled
}
