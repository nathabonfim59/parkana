package query

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/parkana/internal/catalog"
	"github.com/nathabonfim59/parkana/internal/objstore"
	"github.com/nathabonfim59/parkana/internal/plan"
	"github.com/nathabonfim59/parkana/internal/plan/plantest"
	"github.com/nathabonfim59/parkana/internal/tenant"
)

func acquireFiles(n int) []catalog.File {
	files := make([]catalog.File, n)
	for i := range files {
		files[i].Key = fmt.Sprintf("default/f%02d", i)
	}
	return files
}

// fakeLeases is a resolver that takes delay(i) for file i and fails with fail(i).
type fakeLeases struct {
	delay           func(i int) time.Duration
	fail            func(i int) error
	running, peak   atomic.Int64
	started, leased atomic.Int64
}

func (r *fakeLeases) Acquire(ctx context.Context, _ tenant.ID, key string) (string, func(), error) {
	var i int
	if _, err := fmt.Sscanf(key, "default/f%d", &i); err != nil {
		return "", nil, err
	}
	r.started.Add(1)
	n := r.running.Add(1)
	defer r.running.Add(-1)
	for p := r.peak.Load(); n > p && !r.peak.CompareAndSwap(p, n); p = r.peak.Load() {
	}
	select {
	case <-time.After(r.delay(i)):
	case <-ctx.Done():
		return "", nil, ctx.Err()
	}
	if err := r.fail(i); err != nil {
		return "", nil, err
	}
	r.leased.Add(1)
	return key, sync.OnceFunc(func() { r.leased.Add(-1) }), nil
}

func TestAcquireAll(t *testing.T) {
	ok := func(int) error { return nil }
	boom := errors.New("boom")
	missing := func(at ...int) func(int) error {
		return func(i int) error {
			for _, a := range at {
				if i == a {
					return fmt.Errorf("get %d: %w", i, fs.ErrNotExist)
				}
			}
			return nil
		}
	}
	reverse := func(i int) time.Duration { return time.Duration(100-i) * time.Millisecond }
	same := func(int) time.Duration { return 10 * time.Millisecond }

	t.Run("keeps-order-and-limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := &fakeLeases{delay: reverse, fail: ok}
			files := acquireFiles(30)
			leases, err := acquireAll(t.Context(), r, tenant.Default, files, 8)
			if err != nil {
				t.Fatal(err)
			}
			for i, l := range leases {
				if l.path != files[i].Key {
					t.Errorf("lease %d is for %s", i, l.path)
				}
			}
			if p := r.peak.Load(); p != 8 {
				t.Errorf("%d at a time, want 8", p)
			}
			for _, l := range leases {
				l.release()
			}
			if n := r.leased.Load(); n != 0 {
				t.Errorf("%d leases left", n)
			}
		})
	})
	for _, tc := range []struct {
		name            string
		fail            func(int) error
		disappeared     bool
		is              error
		startedAtMost   int64
		cancelAfter     time.Duration
		wantDescription string
	}{
		{name: "one-missing", fail: missing(3), disappeared: true, is: fs.ErrNotExist, startedAtMost: 16, wantDescription: "f03"},
		// Compaction replaces files together: still one event, still retried.
		{name: "several-missing", fail: missing(2, 3, 5), disappeared: true, is: fs.ErrNotExist, startedAtMost: 16},
		{name: "other-failure", fail: func(i int) error {
			if i == 4 {
				return boom
			}
			return nil
		}, is: boom, startedAtMost: 16, wantDescription: "f04"},
		// A missing file must not hide a failure a retry would not cure.
		{name: "missing-and-other", fail: func(i int) error {
			if i == 4 {
				return boom
			}
			return missing(3)(i)
		}, is: boom, startedAtMost: 16, wantDescription: "f04"},
		{name: "caller-canceled", fail: ok, is: context.Canceled, startedAtMost: 24, cancelAfter: 15 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.cancelAfter > 0 {
					time.AfterFunc(tc.cancelAfter, cancel)
				}
				r := &fakeLeases{delay: same, fail: tc.fail}
				files := acquireFiles(40)
				leases, err := acquireAll(ctx, r, tenant.Default, files, 8)
				if leases != nil || !errors.Is(err, tc.is) || !strings.Contains(fmt.Sprint(err), tc.wantDescription) {
					// Files finishing together may be canceled first; the
					// error must still be one of the injected ones.
					t.Fatalf("got %d leases and error %v, want none and %v", len(leases), err, tc.is)
				}
				if _, got := disappearedObject(ctx, err, files, nil); got != tc.disappeared {
					t.Errorf("classified as disappeared = %v, want %v: %v", got, tc.disappeared, err)
				}
				if n := r.leased.Load(); n != 0 {
					t.Errorf("%d leases left", n)
				}
				if n := r.started.Load(); n > tc.startedAtMost {
					t.Errorf("%d acquisitions started, want at most %d", n, tc.startedAtMost)
				}
			})
		})
	}
}

// slowStore delays every download and records how many run at once.
type slowStore struct {
	objstore.Store
	running, peak atomic.Int64
}

func (s *slowStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	n := s.running.Add(1)
	defer s.running.Add(-1)
	for p := s.peak.Load(); n > p && !s.peak.CompareAndSwap(p, n); p = s.peak.Load() {
	}
	select {
	case <-time.After(20 * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.Store.Get(ctx, key)
}

// TestObjectCacheLimitsDownloads runs several queries at once over one cache:
// together they stay within the limit, and one that gives up while waiting for
// its turn leaves no download and no slot behind.
func TestObjectCacheLimitsDownloads(t *testing.T) {
	env := newBackendEnv(t, backendS3, hourlyFiles(24))
	store := &slowStore{Store: env.store}
	env.cache.store = store
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			ctx := t.Context()
			if i == 0 {
				short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
				defer cancel()
				ctx = short
			}
			rows, err := collectRows(env.src.Select(ctx, hourlySelection(24, 0, plan.Forward)))
			if i == 0 {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("short query: error %v, want a deadline", err)
				}
			} else if err != nil || len(rows) != 24*60 {
				t.Errorf("got %d rows and error %v, want %d", len(rows), err, 24*60)
			}
		})
	}
	wg.Wait()
	if p := store.peak.Load(); p < 2 || p > maxParallelFetches {
		t.Errorf("%d downloads at once, want 2 to %d", p, maxParallelFetches)
	}
	if n := env.res.liveLeases(); n != 0 {
		t.Errorf("%d leases still held", n)
	}
	if n := len(env.cache.slots); n != 0 {
		t.Errorf("%d download slots still taken", n)
	}
}

// TestSourceRetrySeveralReplaced is the compaction race when one merge replaces
// several files at once and their parallel downloads all miss.
func TestSourceRetrySeveralReplaced(t *testing.T) {
	files := hourlyFiles(6)
	for _, limit := range []int{0, 5000} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			env := newBackendEnv(t, backendS3, files)
			var merged plantest.File
			var old []string
			for i, f := range files {
				merged.Tenant, merged.Stream, merged.Promoted = f.Tenant, f.Stream, f.Promoted
				merged.Rows = append(merged.Rows, f.Rows...)
				old = append(old, env.files[i].Key)
			}
			_, repl := storeFixture(t, env.store, merged)
			env.cat.setHook(func() {
				if err := env.cat.Catalog.ReplaceFiles(t.Context(), tenant.Default, old, []catalog.File{repl}); err != nil {
					t.Error(err)
				}
				for _, key := range old {
					if err := env.store.Delete(t.Context(), key); err != nil {
						t.Error(err)
					}
				}
			})
			rows, err := collectRows(env.src.Select(t.Context(), hourlySelection(6, limit, plan.Backward)))
			if err != nil || len(rows) != 360 {
				t.Errorf("got %d rows and error %v, want 360", len(rows), err)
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

// TestAcquireAllKeepsFailureBesideCancellation has one object missing and
// another whose read breaks while the batch is being stopped. The broken read
// must surface: a retry is only for objects that disappeared.
func TestAcquireAllKeepsFailureBesideCancellation(t *testing.T) {
	files := acquireFiles(2)
	started := make(chan struct{})
	_, err := acquireAll(t.Context(), resolverFunc(func(ctx context.Context, _ tenant.ID, key string) (string, func(), error) {
		if key == files[0].Key {
			<-started
			return "", nil, fs.ErrNotExist
		}
		close(started)
		<-ctx.Done()
		return "", nil, errors.Join(ctx.Err(), io.ErrUnexpectedEOF)
	}), tenant.Default, files, 2)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("error = %v, want %v", err, io.ErrUnexpectedEOF)
	}
	if _, ok := disappearedObject(t.Context(), err, files, nil); ok {
		t.Errorf("classified as a disappeared object: %v", err)
	}
}

func TestOnlyCanceled(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{context.Canceled, true},
		{fmt.Errorf("acquire: %w", context.Canceled), true},
		{errors.Join(context.Canceled, nil), true},
		{errors.Join(context.Canceled, io.ErrUnexpectedEOF), false},
		{fmt.Errorf("a: %w", errors.Join(context.Canceled, io.ErrUnexpectedEOF)), false},
		{context.DeadlineExceeded, false},
		{fs.ErrNotExist, false},
	} {
		if got := onlyCanceled(tc.err); got != tc.want {
			t.Errorf("onlyCanceled(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
