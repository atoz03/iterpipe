package iterpipe_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/atoz03/iterpipe"
)

func TestFromSeq(t *testing.T) {
	got := record(iterpipe.FromSeq(slices.Values([]string{"a", "b"})))
	expect(t, "number of pairs", len(got), 2)
	for i, want := range []string{"a", "b"} {
		expect(t, "value", got[i].value, want)
		expect(t, "error", got[i].err, nil)
	}

	stopped := false
	for range iterpipe.FromSeq(func(yield func(int) bool) { stopped = !yield(1) }) {
		break
	}
	expect(t, "source stopped", stopped, true)
}

func TestTapError(t *testing.T) {
	err1, err2 := errors.New("1"), errors.New("2")
	var log []any
	seq := iterpipe.TapError(pairs(1, err1, 2, err2), func(err error) { log = append(log, "tap", err) })
	for v, err := range seq {
		log = append(log, v, err)
	}
	// fn comes first, and nothing is changed or dropped.
	expect(t, "sequence of events", log, []any{1, nil, "tap", err1, 0, err1, 2, nil, "tap", err2, 0, err2})
}

func TestTakeUntilError(t *testing.T) {
	err1, err2 := errors.New("1"), errors.New("2")
	for _, tc := range []struct {
		name  string
		src   iter.Seq2[int, error]
		items []int
		errs  []error
	}{
		{"no pairs", pairs(), nil, nil},
		{"no error", pairs(1, 2), []int{1, 2}, nil},
		{"error in between", pairs(1, 2, err1, 3, err2), []int{1, 2}, []error{err1}},
		{"error first", pairs(err1, 1), nil, []error{err1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var items []int
			var errs []error
			for v, err := range iterpipe.TakeUntilError(tc.src) {
				if err != nil {
					errs = append(errs, err)
				} else {
					items = append(items, v)
				}
			}
			expect(t, "items", items, tc.items)
			expect(t, "errors", errs, tc.errs)
		})
	}
}

func TestCollect(t *testing.T) {
	failure := errors.New("failure")
	for _, tc := range []struct {
		name string
		src  iter.Seq2[int, error]
		want []int
		err  error
	}{
		{"no items", pairs(), nil, nil},
		{"items", pairs(1, 2, 3), []int{1, 2, 3}, nil},
		{"items before an error", pairs(1, 2, failure, 3), []int{1, 2}, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := iterpipe.Collect(tc.src)
			expect(t, "items", got, tc.want)
			expect(t, "error", err, tc.err)
		})
	}
}

// Leaving the loop has to stop the source of the stages without goroutines, too.
func TestBreakStopsSource(t *testing.T) {
	for name, apply := range map[string]func(iter.Seq2[int, error]) iter.Seq2[int, error]{
		"TapError":       func(src iter.Seq2[int, error]) iter.Seq2[int, error] { return iterpipe.TapError(src, func(error) {}) },
		"TakeUntilError": iterpipe.TakeUntilError[int],
	} {
		stopped := false
		src := func(yield func(int, error) bool) { stopped = yield(1, nil) && !yield(2, nil) }
		for v := range apply(src) {
			if v == 2 {
				break
			}
		}
		expect(t, name+" stopped its source", stopped, true)
	}
}

func TestInvalidArguments(t *testing.T) {
	ctx := t.Context()
	var noContext context.Context
	src := untouched(t)
	fetch := func(context.Context, int) ([]int, int, error) {
		t.Error("fetch was called")
		return nil, 0, nil
	}
	mapped := func(opts ...iterpipe.MapOption) iter.Seq2[int, error] {
		return iterpipe.MapConcurrent(ctx, src, identity, opts...)
	}
	for name, seq := range map[string]iter.Seq2[int, error]{
		"FromSeq: source":            iterpipe.FromSeq[int](nil),
		"TapError: source":           iterpipe.TapError[int](nil, func(error) {}),
		"TapError: function":         iterpipe.TapError(src, nil),
		"TakeUntilError: source":     iterpipe.TakeUntilError[int](nil),
		"Paginate: context":          iterpipe.Paginate(noContext, 1, fetch),
		"Paginate: function":         iterpipe.Paginate[int](ctx, "", nil),
		"MapConcurrent: context":     iterpipe.MapConcurrent(noContext, src, identity),
		"MapConcurrent: source":      iterpipe.MapConcurrent(ctx, nil, identity),
		"MapConcurrent: function":    iterpipe.MapConcurrent[int, int](ctx, src, nil),
		"MapConcurrent: workers 0":   mapped(iterpipe.WithWorkers(0)),
		"MapConcurrent: workers -1":  mapped(iterpipe.WithWorkers(-1)),
		"MapConcurrent: workers max": mapped(iterpipe.WithWorkers(math.MaxInt)),
		"MapConcurrent: buffer -1":   mapped(iterpipe.WithBuffer(-1)),
		"MapConcurrent: buffer min":  mapped(iterpipe.WithBuffer(math.MinInt)),
		"MapConcurrent: buffer max":  mapped(iterpipe.WithBuffer(math.MaxInt)),
		"MapConcurrent: both max":    mapped(iterpipe.WithWorkers(math.MaxInt), iterpipe.WithBuffer(math.MaxInt)),
		"Batch: context":             firsts(iterpipe.Batch(noContext, src, 1, 0)),
		"Batch: source":              firsts(iterpipe.Batch[int](ctx, nil, 1, 0)),
		"Batch: size 0":              firsts(iterpipe.Batch(ctx, src, 0, time.Second)),
		"Batch: size -1":             firsts(iterpipe.Batch(ctx, src, -1, time.Second)),
		"Batch: timeout":             firsts(iterpipe.Batch(ctx, src, 1, -time.Second)),
	} {
		t.Run(name, func(t *testing.T) {
			got := record(seq)
			if len(got) != 1 || !errors.Is(got[0].err, iterpipe.ErrInvalidArgument) {
				t.Fatalf("got %v, want one error that matches ErrInvalidArgument", got)
			}
			t.Log(got[0].err)
			for range seq {
				break // must not yield after that
			}
		})
	}
	if got, err := iterpipe.Collect[int](nil); got != nil || !errors.Is(err, iterpipe.ErrInvalidArgument) {
		t.Errorf("Collect: got %v and error %v, want ErrInvalidArgument", got, err)
	}
}

// numbers is a pipeline of all stages that ends in the numbers 0 to 19, in
// batches of 4. Every step takes some time and heeds its context.
func numbers(ctx context.Context) iter.Seq2[[]int, error] {
	wait := func(ctx context.Context, d time.Duration) error {
		select {
		case <-time.After(d):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	fetch := func(ctx context.Context, page int) (items []int, next int, err error) {
		if page < 3 {
			next = page + 1
		}
		first := page * 5
		return []int{first, first + 1, first + 2, first + 3, first + 4}, next, wait(ctx, 100*ms)
	}
	process := func(ctx context.Context, n int) (int, error) {
		return n, wait(ctx, time.Duration(20+n%3*10)*ms)
	}
	mapped := iterpipe.MapConcurrent(ctx, iterpipe.Paginate(ctx, 0, fetch), process, iterpipe.WithWorkers(3))
	return iterpipe.TakeUntilError(iterpipe.Batch(ctx, mapped, 4, time.Second))
}

func TestPipeline(t *testing.T) {
	bubble(t, func(t *testing.T) {
		got, err := iterpipe.Collect(numbers(t.Context()))
		expect(t, "error", err, nil)
		expect(t, "batches", got, [][]int{{0, 1, 2, 3}, {4, 5, 6, 7}, {8, 9, 10, 11}, {12, 13, 14, 15}, {16, 17, 18, 19}})
	})
}

// Whenever the deadline hits, the pipeline has to end at that moment, with an
// error if anything is missing.
func TestPipelineDeadlineAtAnyTime(t *testing.T) {
	complete := 0
	for deadline := time.Duration(0); deadline <= 600*ms; deadline += 3 * ms {
		t.Run(deadline.String(), func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), deadline)
				defer cancel()
				start := time.Now()
				batches, err := iterpipe.Collect(numbers(ctx))
				items := slices.Concat(batches...)
				for i, n := range items {
					if i != n {
						t.Fatalf("got %v, which are not the first numbers", items)
					}
				}
				switch {
				case err != nil:
					expect(t, "end", time.Since(start), deadline)
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("unexpected error %v", err)
					}
				case len(items) != 20:
					t.Errorf("got only %v, but no error", items)
				default:
					complete++
				}
			})
		})
	}
	if complete == 0 {
		t.Error("no deadline was long enough")
	}
}

// Whenever the consumer leaves, nothing may be left behind, and it must not take
// longer than the step that is in progress.
func TestPipelineBreakAtAnyBatch(t *testing.T) {
	for leaveAt := 1; leaveAt <= 5; leaveAt++ {
		t.Run(fmt.Sprint("batch ", leaveAt), func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				var left time.Time
				n := 0
				for _, err := range numbers(t.Context()) {
					expect(t, "error", err, nil)
					if n++; n == leaveAt {
						left = time.Now()
						break
					}
				}
				if d := time.Since(left); d > 100*ms {
					t.Errorf("leaving the loop took %v", d)
				}
			})
		})
	}
}
