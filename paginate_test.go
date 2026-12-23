package iterpipe_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atoz03/iterpipe"
)

var errAPI = errors.New("service unavailable")

// api serves pages of numbers. The keys are the cursors.
type api struct {
	pages   map[string]page
	fetched []string // the cursors of all calls
}

type page struct {
	items []int
	next  string
	err   error
}

func (a *api) fetch(_ context.Context, cursor string) ([]int, string, error) {
	a.fetched = append(a.fetched, cursor)
	p := a.pages[cursor]
	return p.items, p.next, p.err
}

func TestPaginate(t *testing.T) {
	threePages := map[string]page{
		"":  {items: []int{1, 2}, next: "b"},
		"b": {items: []int{3}, next: "c"},
		"c": {items: []int{4, 5}},
	}
	for _, tc := range []struct {
		name    string
		pages   map[string]page
		start   string
		items   []int
		err     error
		fetched []string
	}{
		{
			name:    "all pages",
			pages:   threePages,
			items:   []int{1, 2, 3, 4, 5},
			fetched: []string{"", "b", "c"},
		},
		{
			name:    "from a saved cursor",
			pages:   threePages,
			start:   "b",
			items:   []int{3, 4, 5},
			fetched: []string{"b", "c"},
		},
		{
			name:    "empty pages",
			pages:   map[string]page{"": {next: "b"}, "b": {next: "c"}, "c": {items: []int{1}, next: "d"}},
			items:   []int{1},
			fetched: []string{"", "b", "c", "d"},
		},
		{
			name:    "no items",
			fetched: []string{""},
		},
		{
			name: "failure",
			pages: map[string]page{
				"":  {items: []int{1, 2}, next: "b"},
				"b": {items: []int{3}, next: "c", err: errAPI},
			},
			items:   []int{1, 2},
			err:     errAPI,
			fetched: []string{"", "b"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &api{pages: tc.pages}
			var items []int
			var errs []error
			for item, err := range iterpipe.Paginate(t.Context(), tc.start, a.fetch) {
				if err != nil {
					errs = append(errs, err)
					continue // the sequence has to end by itself
				}
				items = append(items, item)
			}
			var wantErrs []error
			if tc.err != nil {
				wantErrs = []error{tc.err}
			}
			expect(t, "items", items, tc.items)
			expect(t, "errors", errs, wantErrs)
			expect(t, "cursors", a.fetched, tc.fetched)
		})
	}
}

func TestPaginatePageNumbers(t *testing.T) {
	const lastPage = 3
	fetch := func(_ context.Context, page int) ([]string, int, error) {
		next := page + 1
		if page == lastPage {
			next = 0
		}
		return []string{fmt.Sprint("item of page ", page)}, next, nil
	}
	got, err := iterpipe.Collect(iterpipe.Paginate(t.Context(), 1, fetch))
	expect(t, "items", got, []string{"item of page 1", "item of page 2", "item of page 3"})
	expect(t, "error", err, nil)
}

// Some SDKs use pointers for page tokens, with nil at both ends.
func TestPaginatePointerCursor(t *testing.T) {
	second := "second"
	fetch := func(_ context.Context, token *string) ([]int, *string, error) {
		if token == nil {
			return []int{1}, &second, nil
		}
		return []int{2}, nil, nil
	}
	got, err := iterpipe.Collect(iterpipe.Paginate(t.Context(), nil, fetch))
	expect(t, "items", got, []int{1, 2})
	expect(t, "error", err, nil)
}

func TestPaginateRunsAgain(t *testing.T) {
	a := &api{pages: map[string]page{"": {items: []int{1}, next: "b"}, "b": {items: []int{2}}}}
	seq := iterpipe.Paginate(t.Context(), "", a.fetch)
	expect(t, "calls before the loop", len(a.fetched), 0)
	for range 2 {
		got, err := iterpipe.Collect(seq)
		expect(t, "items", got, []int{1, 2})
		expect(t, "error", err, nil)
	}
	expect(t, "cursors", a.fetched, []string{"", "b", "", "b"})
}

// A page is only fetched when the consumer asks for its first item.
func TestPaginateBreak(t *testing.T) {
	for leaveAt := 1; leaveAt <= 2; leaveAt++ {
		a := &api{pages: map[string]page{"": {items: []int{1, 2}, next: "b"}}}
		for item := range iterpipe.Paginate(t.Context(), "", a.fetch) {
			if item == leaveAt {
				break
			}
		}
		expect(t, "cursors", a.fetched, []string{""})
	}
}

func TestPaginateCanceledInLoop(t *testing.T) {
	pages := map[string]page{"": {items: []int{1, 2}, next: "b"}, "b": {items: []int{3, 4}}}
	for _, tc := range []struct {
		cancelAt int // 0 means before the loop
		items    []int
		errs     []error
		fetched  []string
	}{
		{0, nil, []error{context.Canceled}, nil},
		{1, []int{1}, []error{context.Canceled}, []string{""}},
		{2, []int{1, 2}, []error{context.Canceled}, []string{""}},
		{3, []int{1, 2, 3}, []error{context.Canceled}, []string{"", "b"}},
		// Nothing is missing here, so there is nothing to report.
		{4, []int{1, 2, 3, 4}, nil, []string{"", "b"}},
	} {
		t.Run(fmt.Sprint("at item ", tc.cancelAt), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelAt == 0 {
				cancel()
			}
			a := &api{pages: pages}
			var items []int
			var errs []error
			for item, err := range iterpipe.Paginate(ctx, "", a.fetch) {
				if err != nil {
					errs = append(errs, err)
					continue
				}
				items = append(items, item)
				if item == tc.cancelAt {
					cancel()
				}
			}
			expect(t, "items", items, tc.items)
			expect(t, "errors", errs, tc.errs)
			expect(t, "cursors", a.fetched, tc.fetched)
		})
	}
}

func TestPaginateInterruptedFetch(t *testing.T) {
	bubble(t, func(t *testing.T) {
		// fetch waits for ctx to be done and returns the error that fail makes.
		run := func(ctx context.Context, fail func() error) []event[int] {
			fetch := func(ctx context.Context, _ string) ([]int, string, error) {
				<-ctx.Done()
				return nil, "", fail()
			}
			return record(iterpipe.Paginate(ctx, "", fetch))
		}

		// An error that shows the reason already is left alone.
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		wrapped := fmt.Errorf("GET /users: %w", context.DeadlineExceeded)
		expect(t, "pairs", run(ctx, func() error { return wrapped }), []event[int]{{time.Second, 0, wrapped}})

		// Any other error is supplemented.
		shutdown := errors.New("shutdown")
		ctx, cancel = context.WithTimeoutCause(t.Context(), time.Second, shutdown)
		defer cancel()
		got := run(ctx, func() error { return errAPI })
		if len(got) != 1 {
			t.Fatalf("got %v, want one error", got)
		}
		for _, want := range []error{context.DeadlineExceeded, shutdown, errAPI} {
			if !errors.Is(got[0].err, want) {
				t.Errorf("error %q doesn't match %q", got[0].err, want)
			}
		}
	})
}

// A fetch may also return without an error although ctx has interrupted it. What
// it returns must not pass for a page, and least of all for the last one.
func TestPaginateInterruptedFetchHidesError(t *testing.T) {
	shutdown := errors.New("shutdown")
	for _, tc := range []struct {
		name string
		page page
	}{
		{"empty last page", page{}},
		{"last page", page{items: []int{2, 3}}},
		{"empty page", page{next: "c"}},
		{"page", page{items: []int{2, 3}, next: "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			a := &api{pages: map[string]page{"": {items: []int{1}, next: "b"}, "b": tc.page}}
			fetch := func(ctx context.Context, cursor string) ([]int, string, error) {
				if cursor == "b" {
					cancel(shutdown)
					<-ctx.Done()
				}
				return a.fetch(ctx, cursor)
			}
			items, err := iterpipe.Collect(iterpipe.Paginate(ctx, "", fetch))
			expect(t, "items", items, []int{1})
			expect(t, "cursors", a.fetched, []string{"", "b"})
			for _, want := range []error{context.Canceled, shutdown} {
				if !errors.Is(err, want) {
					t.Errorf("got error %v, want one that matches %q", err, want)
				}
			}
		})
	}
}

// fuse is a context that is canceled right after somebody has looked at it for the
// n-th time and has found that it is not done.
type fuse struct {
	context.Context
	cancel context.CancelFunc
	looks  atomic.Int64 // number of looks that are left
}

func newFuse(ctx context.Context, n int) *fuse {
	f := new(fuse)
	f.Context, f.cancel = context.WithCancel(ctx)
	f.looks.Store(int64(n))
	return f
}

func (f *fuse) Err() error {
	err := f.Context.Err()
	if f.looks.Add(-1) == 0 {
		f.cancel()
	}
	return err
}

// foreign is a context that doesn't show where it comes from, like one with its
// own idea of Value. A context derived from it is not canceled together with it,
// but a moment later, by a goroutine.
type foreign struct{ context.Context }

func (foreign) Value(any) any { return nil }

// There must not be a moment at which a cancel passes for the end of the pages. A
// stage with another context could not tell the difference.
func TestPaginateCanceledAtAnyMoment(t *testing.T) {
	pages := map[string]page{"": {items: []int{1, 2}, next: "b"}, "b": {next: "c"}, "c": {items: []int{3, 4}}}
	plain := func(ctx context.Context) context.Context { return ctx }
	stage := func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return iterpipe.MapConcurrent(t.Context(), src, identity)
	}
	for _, tc := range []struct {
		name  string
		wrap  func(context.Context) context.Context
		apply func(iter.Seq2[int, error]) iter.Seq2[int, error]
	}{
		{"loop", plain, func(src iter.Seq2[int, error]) iter.Seq2[int, error] { return src }},
		{"stage", plain, stage},
		{"stage, foreign context", func(ctx context.Context) context.Context { return foreign{ctx} }, stage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for n, done := 1, false; !done; n++ {
				ctx := newFuse(t.Context(), n)
				a := &api{pages: pages}
				fetch := func(fetchCtx context.Context, cursor string) ([]int, string, error) {
					if ctx.Context.Err() != nil {
						return nil, "", nil // interrupted, and hides it
					}
					return a.fetch(fetchCtx, cursor)
				}
				items, err := iterpipe.Collect(tc.apply(iterpipe.Paginate(tc.wrap(ctx), "", fetch)))
				switch {
				case err == nil:
					expect(t, fmt.Sprintf("items without an error, canceled after look %d", n), items, []int{1, 2, 3, 4})
				case !errors.Is(err, context.Canceled):
					t.Errorf("canceled after look %d: unexpected error %v", n, err)
				}
				done = ctx.looks.Load() > 0 // The iteration was over before that.
				ctx.cancel()
			}
		})
	}
}

// When fetch returns because ctx is done, the context that it has got may still be
// a moment behind. Paginate must not rely on that one. If the next stage has a
// context of its own, nobody else notices that pages are missing.
func TestPaginateCanceledBeforeContextOfFetch(t *testing.T) {
	// With a single thread, the goroutine that would cancel the context of fetch
	// doesn't run before fetch has returned.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for _, tc := range []struct {
		name string
		page page // what the interrupted fetch returns
	}{
		{"empty last page", page{}},
		{"last page", page{items: []int{2, 3}}},
		{"empty page", page{next: "c"}},
		{"page", page{items: []int{2, 3}, next: "c"}},
		{"error", page{err: errAPI}},
	} {
		for _, stage := range stages {
			t.Run(tc.name+"/"+stage.name, func(t *testing.T) {
				behind := 0 // number of rounds in which the context of fetch was
				for round := 0; round < 100 && !t.Failed(); round++ {
					ctx, cancel := context.WithCancel(context.Background())
					a := &api{pages: map[string]page{"": {items: []int{1}, next: "b"}, "b": tc.page}}
					fetch := func(fetchCtx context.Context, cursor string) ([]int, string, error) {
						if cursor == "b" {
							cancel()
							if fetchCtx.Err() == nil {
								behind++
							}
						}
						return a.fetch(fetchCtx, cursor)
					}
					var items []int
					var errs []error
					for item, err := range stage.apply(t.Context(), iterpipe.Paginate(foreign{ctx}, "", fetch)) {
						if err != nil {
							errs = append(errs, err)
							continue
						}
						items = append(items, item)
					}
					expect(t, "items", items, []int{1})
					expect(t, "cursors", a.fetched, []string{"", "b"})
					if len(errs) != 1 {
						t.Fatalf("got errors %v, want one", errs)
					}
					for _, want := range []error{context.Canceled, tc.page.err} {
						if want != nil && !errors.Is(errs[0], want) {
							t.Errorf("got error %v, want one that matches %q", errs[0], want)
						}
					}
				}
				if behind == 0 {
					t.Error("the context of fetch was never behind, so this has tested nothing")
				}
			})
		}
	}
}
