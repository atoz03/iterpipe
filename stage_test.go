package iterpipe_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/atoz03/iterpipe"
)

// The tests in this file cover what all concurrent stages have in common: how
// they start, how they end, and what happens to their source.

// stage applies a concurrent stage to a source, in such a way that every item of
// the source becomes an item of the result, at the latest after 100ms.
type stage func(context.Context, iter.Seq2[int, error]) iter.Seq2[int, error]

var stages = []struct {
	name  string
	apply stage
}{
	{"MapConcurrent/ordered", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return iterpipe.MapConcurrent(ctx, src, identity, iterpipe.WithWorkers(2))
	}},
	{"MapConcurrent/unordered", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return iterpipe.MapConcurrent(ctx, src, identity, iterpipe.WithWorkers(1), iterpipe.WithOrdered(false))
	}},
	{"Batch/size", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return firsts(iterpipe.Batch(ctx, src, 1, 0))
	}},
	{"Batch/timeout", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return firsts(iterpipe.Batch(ctx, src, 1000, 100*time.Millisecond))
	}},
}

func forEachStage(t *testing.T, test func(t *testing.T, apply stage)) {
	t.Helper()
	for _, s := range stages {
		t.Run(s.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) { test(t, s.apply) })
		})
	}
}

func TestStageEmptySource(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		expect(t, "pairs", record(apply(t.Context(), ints(0))), nil)
	})
}

func TestStageRunsAgain(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		seq := apply(t.Context(), timed(0, time.Second, 2*time.Second))
		for range 2 {
			got, err := iterpipe.Collect(seq)
			expect(t, "items", got, []int{0, 1, 2})
			expect(t, "error", err, nil)
		}
	})
}

func TestStageContextDoneBefore(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		want := []event[int]{{err: context.Canceled}}
		expect(t, "pairs", record(apply(ctx, untouched(t))), want)
	})
}

// The pair after a cancel in the body of the loop must be the error, although
// there are more items to be had.
func TestStageCanceledInLoop(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		items, stopped := 0, false
		src := func(yield func(int, error) bool) {
			defer func() { stopped = true }()
			for i := 0; yield(i, nil); i++ {
				time.Sleep(200 * time.Millisecond)
			}
		}
		var errs []error
		for _, err := range apply(ctx, src) {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if items++; items == 3 {
				synctest.Wait()
				cancel()
			}
		}
		expect(t, "items", items, 3)
		expect(t, "errors", errs, []error{context.Canceled})
		expect(t, "source stopped", stopped, true)
	})
}

func TestStageDeadlineWhileSourceBlocks(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		src := func(yield func(int, error) bool) {
			if yield(7, nil) {
				<-ctx.Done()
			}
		}
		start := time.Now()
		got := record(apply(ctx, src))
		if len(got) != 2 {
			t.Fatalf("got %v, want an item and an error", got)
		}
		expect(t, "item", got[0].value, 7)
		expect(t, "last pair", got[1], event[int]{5 * time.Second, 0, context.DeadlineExceeded})
		expect(t, "duration", time.Since(start), 5*time.Second)
	})
}

// A source that ends without a word when ctx is done must not make the sequence
// look complete.
func TestStageSourceEndsSilently(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		for range 100 {
			ctx, cancel := context.WithCancel(t.Context())
			src := func(yield func(int, error) bool) {
				for i := 0; ctx.Err() == nil && yield(i, nil); i++ {
					if i == 3 {
						cancel()
					}
				}
			}
			if _, err := iterpipe.Collect(apply(ctx, src)); !errors.Is(err, context.Canceled) {
				t.Fatalf("got error %v, want %v", err, context.Canceled)
			}
		}
	})
}

func TestStageCancelCause(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		shutdown := errors.New("shutdown")
		for _, cause := range []error{shutdown, fmt.Errorf("%w: %w", shutdown, context.Canceled)} {
			ctx, cancel := context.WithCancelCause(t.Context())
			cancel(cause)
			_, err := iterpipe.Collect(apply(ctx, untouched(t)))
			if !errors.Is(err, context.Canceled) || !errors.Is(err, shutdown) {
				t.Errorf("error %q doesn't match both the error and the cause of the context", err)
			}
		}
	})
}

// The loop must not end before a source that is only busy has returned.
func TestStageBreakWithBusySource(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		start := time.Now()
		var stoppedAt time.Duration
		src := func(yield func(int, error) bool) {
			defer func() { stoppedAt = time.Since(start) }()
			for i := 0; yield(i, nil); i++ {
				time.Sleep(300 * time.Millisecond)
			}
		}
		for range apply(t.Context(), src) {
			synctest.Wait() // until the source is busy
			break
		}
		expect(t, "end of the source", stoppedAt, 300*time.Millisecond)
		expect(t, "end of the loop", time.Since(start), 300*time.Millisecond)
	})
}

// A break must not hang if the source is blocked. The deferred cancel that
// everybody writes has to be enough to get rid of the source.
func TestStageBreakWithBlockedSource(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		src := func(yield func(int, error) bool) {
			if yield(0, nil) {
				<-ctx.Done()
			}
			stopped = true
		}
		var left time.Time
		for range apply(ctx, src) {
			synctest.Wait() // until the source is blocked
			left = time.Now()
			break
		}
		expect(t, "time to leave the loop", time.Since(left), time.Second)
		cancel()
		synctest.Wait()
		expect(t, "source stopped", stopped, true)
	})
}

// A source that ignores its context cannot hold up the error. But the loop doesn't
// end before the source has yielded again, because it might as well be cleaning up.
func TestStageSourceIgnoresContext(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		more := true
		src := func(yield func(int, error) bool) {
			if yield(0, nil) {
				time.Sleep(10 * time.Second)
				more = yield(1, nil)
			}
		}
		start := time.Now()
		got := record(apply(ctx, src))
		expect(t, "last pair", got[len(got)-1], event[int]{2 * time.Second, 0, context.DeadlineExceeded})
		expect(t, "end of the loop", time.Since(start), 10*time.Second)
		expect(t, "result of the late yield", more, false)
	})
}

// The source may be a stage that ends while the stage after it is full. The pairs
// that this one holds are not lost, and the last pair has to wait for its turn.
func TestStageKeepsPairsWhenSourceEnds(t *testing.T) {
	sources := []struct {
		name string
		seq  func(ctx context.Context) iter.Seq2[int, error]
		last error
	}{
		{"its own context is done", func(ctx context.Context) iter.Seq2[int, error] {
			ctx, cancel := context.WithCancel(ctx)
			fetch := func(_ context.Context, page int) ([]int, int, error) {
				if page == 6 {
					time.AfterFunc(500*time.Millisecond, cancel)
				}
				return []int{page - 1}, page + 1, nil
			}
			return iterpipe.Paginate(ctx, 1, fetch)
		}, context.Canceled},
		{"it recovers from a panic", func(ctx context.Context) iter.Seq2[int, error] {
			fn := func(_ context.Context, n int) (int, error) {
				if n == 6 {
					time.Sleep(500 * time.Millisecond)
					panicInFunction()
				}
				return n, nil
			}
			return func(yield func(int, error) bool) {
				defer func() { yield(0, recover().(error)) }()
				iterpipe.MapConcurrent(ctx, ints(100), fn, iterpipe.WithWorkers(1), iterpipe.WithBuffer(0))(yield)
			}
		}, errPanic},
		{"it recovers from a panic in the middle of a step", func(ctx context.Context) iter.Seq2[int, error] {
			fn := func(_ context.Context, n int) (int, error) {
				if n == 6 {
					time.Sleep(500 * time.Millisecond)
					panicInFunction()
				}
				return n, nil
			}
			return func(yield func(int, error) bool) {
				defer func() { yield(0, recover().(error)) }()
				// This one yields two pairs at a time.
				for n, err := range iterpipe.MapConcurrent(ctx, ints(100), fn, iterpipe.WithWorkers(1), iterpipe.WithBuffer(0)) {
					if n%2 == 0 {
						continue
					}
					if !yield(n-1, err) || !yield(n, err) {
						return
					}
				}
			}
		}, errPanic},
	}
	one := func(_ context.Context, n int) ([]int, error) { return []int{n}, nil }
	for _, tc := range []struct {
		name  string
		apply func(context.Context, iter.Seq2[int, error]) iter.Seq2[[]int, error]
	}{
		{"MapConcurrent/ordered", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[[]int, error] {
			return iterpipe.MapConcurrent(ctx, src, one, iterpipe.WithWorkers(2))
		}},
		{"MapConcurrent/unordered", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[[]int, error] {
			return iterpipe.MapConcurrent(ctx, src, one, iterpipe.WithWorkers(1), iterpipe.WithOrdered(false))
		}},
		{"Batch/single items", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[[]int, error] {
			return iterpipe.Batch(ctx, src, 1, 0)
		}},
		{"Batch/size", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[[]int, error] {
			return iterpipe.Batch(ctx, src, 3, 0)
		}},
		{"Batch/timeout", func(ctx context.Context, src iter.Seq2[int, error]) iter.Seq2[[]int, error] {
			return iterpipe.Batch(ctx, src, 3, 100*time.Millisecond)
		}},
	} {
		for _, src := range sources {
			t.Run(tc.name+"/"+src.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var items []int
					var errs []error
					for batch, err := range tc.apply(t.Context(), src.seq(t.Context())) {
						if len(errs) > 0 {
							t.Errorf("got %v and error %v after the error", batch, err)
						}
						if err != nil {
							errs = append(errs, err)
						}
						items = append(items, batch...)
						time.Sleep(time.Second) // so the stage is full most of the time
					}
					expect(t, "items", items, []int{0, 1, 2, 3, 4, 5})
					if len(errs) != 1 || !errors.Is(errs[0], src.last) {
						t.Errorf("got errors %v, want only %q", errs, src.last)
					}
				})
			})
		}
	}
}

// A stage doesn't ask its source for more pairs than it has room for. This also
// goes for a source that has recovered from the failure of a stage before.
func TestStageKeepsLimitAfterFailureInSource(t *testing.T) {
	for _, s := range stages {
		t.Run(s.name, func(t *testing.T) {
			var asked [2]int
			for i, fails := range []bool{false, true} {
				bubble(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					fn := func(context.Context, int) (int, error) {
						time.Sleep(time.Second)
						panic(errPanic) // several times at once
					}
					src := func(yield func(int, error) bool) {
						if fails {
							value := catch(func() { iterpipe.MapConcurrent(ctx, ints(3), fn, iterpipe.WithWorkers(3))(yield) })
							if value == nil {
								t.Error("the stage in the source didn't panic")
							}
						}
						for n := 0; yield(n, nil); n++ {
							asked[i]++
						}
					}
					for range s.apply(ctx, src) {
						time.Sleep(time.Second) // enough for the stage to become full
						break
					}
				})
			}
			expect(t, "pairs after a failure", asked[1], asked[0])
		})
	}
}

func TestStageConsumerPanics(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		stopped := false
		src := func(yield func(int, error) bool) {
			defer func() { stopped = true }()
			for i := 0; yield(i, nil); i++ {
				time.Sleep(200 * time.Millisecond)
			}
		}
		defer func() {
			expect(t, "panic", recover(), any("consumer"))
			expect(t, "source stopped", stopped, true)
		}()
		for range apply(t.Context(), src) {
			panic("consumer")
		}
	})
}

var errPanic = errors.New("the value of a panic")

// catch calls f and returns the value of its panic.
func catch(f func()) (value any) {
	defer func() { value = recover() }()
	f()
	return nil
}

func TestStageSourcePanics(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		src := func(yield func(int, error) bool) {
			yield(0, nil)
			time.Sleep(time.Second)
			panicInSource()
		}
		items := 0
		value := catch(func() {
			for range apply(t.Context(), src) {
				items++
			}
		})
		expect(t, "items before the panic", items, 1)
		err, ok := value.(error)
		if !ok || !errors.Is(err, errPanic) {
			t.Fatalf("got panic %v, want an error that wraps %q", value, errPanic)
		}
		if !strings.HasPrefix(err.Error(), errPanic.Error()) || !strings.Contains(err.Error(), "panicInSource") {
			t.Errorf("the panic doesn't show the value and the stack trace: %v", err)
		}
	})
}

func panicInSource() { panic(errPanic) }

// A panic that crosses several stages keeps its first stack trace, and only that.
func TestStagePanicCrossesStages(t *testing.T) {
	bubble(t, func(t *testing.T) {
		fn := func(context.Context, int) (int, error) { panic("inner") }
		seq := iterpipe.Batch(t.Context(), iterpipe.MapConcurrent(t.Context(), ints(3), fn), 2, 0)
		value := fmt.Sprint(catch(func() { _, _ = iterpipe.Collect(seq) }))
		if !strings.HasPrefix(value, "inner\n") || strings.Count(value, "[running") != 1 {
			t.Errorf("want the value of the panic and one stack trace, got:\n%s", value)
		}
	})
}

// runtime.Goexit, which t.FailNow calls, must not leave the consumer waiting.
func TestStageSourceCallsGoexit(t *testing.T) {
	forEachStage(t, func(t *testing.T, apply stage) {
		src := func(yield func(int, error) bool) {
			yield(0, nil)
			runtime.Goexit()
		}
		ended, returned := false, false
		go func() {
			defer func() { ended = recover() == nil }()
			for range apply(t.Context(), src) {
			}
			returned = true
		}()
		time.Sleep(time.Minute)
		synctest.Wait()
		expect(t, "goroutine of the consumer ended", ended, true)
		expect(t, "loop ended normally", returned, false)
	})
}

// If the consumer has left a blocked source behind, nobody is there to receive
// its panic. It must crash the program and not get lost.
func TestStageAbandonedSourcePanics(t *testing.T) {
	const child = "ITERPIPE_TEST_CHILD"
	if os.Getenv(child) != "" {
		synctest.Test(t, func(t *testing.T) {
			src := func(yield func(int, error) bool) {
				yield(0, nil)
				time.Sleep(time.Minute)
				panic("abandoned source")
			}
			for range iterpipe.Batch(t.Context(), src, 1, 0) {
				break
			}
			time.Sleep(time.Hour)
		})
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), child+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "panic: abandoned source") {
		t.Errorf("got error %v, want a crash with the panic of the source; output:\n%s", err, out)
	}
}

// TestStress runs random pipelines on the real scheduler and leaves them at
// random points, to give the race detector something to look at. At that time, many
// calls are waiting for nothing but the end of the loop.
func TestStress(t *testing.T) {
	rounds := 3000
	if testing.Short() {
		rounds = 500
	}
	before := runtime.NumGoroutine()
	rnd := rand.New(rand.NewPCG(1, 2))
	for round := range rounds {
		var (
			length  = rnd.IntN(60)
			leaveAt = rnd.IntN(90) // number of items; often more than there are
			cancels = rnd.IntN(2) == 0
			ordered = rnd.IntN(2) == 0
			workers = 1 + rnd.IntN(8)
			buffer  = rnd.IntN(8)
			size    = 1 + rnd.IntN(8)
			timeout = time.Duration(rnd.IntN(3)) * 20 * time.Microsecond
			hangAt  = leaveAt + size + rnd.IntN(10) // enough for the consumer to get there
		)
		ctx, cancel := context.WithCancel(t.Context())
		var calls atomic.Int64
		fn := func(ctx context.Context, n int) (int, error) {
			calls.Add(1)
			defer calls.Add(-1)
			if n >= hangAt {
				<-ctx.Done()
			}
			for range n % 7 {
				runtime.Gosched()
			}
			return n, nil
		}
		mapped := iterpipe.MapConcurrent(ctx, ints(length), fn,
			iterpipe.WithWorkers(workers), iterpipe.WithBuffer(buffer), iterpipe.WithOrdered(ordered))

		var got []int
		var last error
		left := false
		for batch, err := range iterpipe.Batch(ctx, mapped, size, timeout) {
			if last != nil {
				t.Fatalf("round %d: got a pair after the error %v", round, last)
			}
			if last = err; err != nil {
				continue
			}
			if len(batch) == 0 || len(batch) > size {
				t.Fatalf("round %d: batch of %d items, size is %d", round, len(batch), size)
			}
			got = append(got, batch...)
			if len(got) >= leaveAt {
				if cancels {
					cancel()
					continue
				}
				left = true
				break
			}
		}
		if n := calls.Load(); n != 0 {
			t.Fatalf("round %d: %d calls of fn after the loop", round, n)
		}
		canceled := ctx.Err() != nil
		cancel()

		if !ordered {
			slices.Sort(got)
			if len(slices.Compact(slices.Clone(got))) != len(got) {
				t.Fatalf("round %d: duplicates in %v", round, got)
			}
		}
		complete := !left && last == nil
		if ordered || complete {
			for i, n := range got {
				if i != n {
					t.Fatalf("round %d: item %d is %d", round, i, n)
				}
			}
		}
		if complete && len(got) != length {
			t.Fatalf("round %d: got %d of %d items and no error", round, len(got), length)
		}
		if last != nil && (!canceled || !errors.Is(last, context.Canceled)) {
			t.Fatalf("round %d: unexpected error %v", round, last)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > before; {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines, had %d before", runtime.NumGoroutine(), before)
		}
		time.Sleep(time.Millisecond)
	}
}
