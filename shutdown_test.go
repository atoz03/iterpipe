package iterpipe_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/atoz03/iterpipe"
)

// The tests in this file are about the end of a loop: who is told to end, and who
// waits for whom. Sources and functions report themselves when they have ended.
// So the tests see directly whether the loop has waited for them, and don't have
// to look for goroutines.

// work counts the calls of a function, or the iterations of a source.
type work struct{ started, ended atomic.Int64 }

// begin reports a start, and the function that it returns reports the end.
func (w *work) begin() (end func()) {
	w.started.Add(1)
	return func() { w.ended.Add(1) }
}

// expectEnded fails the test if there is work in progress, or if there was none.
func (w *work) expectEnded(t *testing.T, what string) {
	t.Helper()
	if started, ended := w.started.Load(), w.ended.Load(); started == 0 || ended != started {
		t.Errorf("%s: %d have started, and %d have ended", what, started, ended)
	}
}

// cleanup is how long sources and functions need to end after they have been told
// to. It is longer than the time that a stage gives a source that it cannot reach.
const cleanup = 5 * time.Second

// outcome calls f in a new goroutine and tells how the call has ended: with the
// value of a panic, with runtime.Goexit, or with nil if f has returned.
func outcome(f func()) any {
	result := make(chan any)
	go func() {
		var value any = "Goexit"
		defer func() {
			if v := recover(); v != nil {
				value = v
			}
			result <- value
		}()
		f()
		value = nil
	}()
	return <-result
}

// The source fails while all workers wait for their context. The stage has to
// cancel it. Nobody else will.
func TestMapConcurrentSourceFailsDuringCalls(t *testing.T) {
	const workers = 3
	sourcePanics := func() { panic(errPanic) }
	for _, ordered := range []bool{true, false} {
		for _, tc := range []struct {
			name    string
			fail    func()
			cleanup func() // in fn
			took    time.Duration
			want    any
		}{
			{"panic", sourcePanics, func() {}, 0, errPanic},
			{"Goexit", runtime.Goexit, func() {}, 0, "Goexit"},
			{"panic with cleanup", sourcePanics, func() { time.Sleep(cleanup) }, cleanup, errPanic},
			{"Goexit with cleanup", runtime.Goexit, func() { time.Sleep(cleanup) }, cleanup, "Goexit"},
			{"panic before others", sourcePanics, func() { panic("not the first one") }, 0, errPanic},
			{"Goexit before others", runtime.Goexit, func() { panic("not the first one") }, 0, "Goexit"},
		} {
			t.Run(fmt.Sprintf("ordered=%t/%s", ordered, tc.name), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var calls work
					waiting := make(chan struct{})
					fn := func(ctx context.Context, _ int) (int, error) {
						defer calls.begin()()
						waiting <- struct{}{}
						<-ctx.Done()
						tc.cleanup()
						return 0, ctx.Err()
					}
					src := func(yield func(int, error) bool) {
						for i := range workers {
							yield(i, nil)
						}
						for range workers {
							<-waiting
						}
						tc.fail()
					}
					start := time.Now()
					got := outcome(func() {
						for v, err := range iterpipe.MapConcurrent(context.Background(), src, fn,
							iterpipe.WithWorkers(workers), iterpipe.WithOrdered(ordered)) {
							t.Errorf("got the pair %v, %v", v, err)
						}
					})
					calls.expectEnded(t, "calls of fn")
					expect(t, "duration", time.Since(start), tc.took)
					if err, _ := got.(error); errors.Is(err, errPanic) {
						got = errPanic
					}
					if got != tc.want {
						t.Errorf("the loop ended with %v, want %v", got, tc.want)
					}
				})
			})
		}
	}
}

// pipeline is a chain of stages that begins with a call of MapConcurrent.
type pipeline func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc) iter.Seq2[int, error]

type mapFunc = func(context.Context, int) (int, error)

var pipelines = []struct {
	name  string
	build pipeline
}{
	{"MapConcurrent", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc) iter.Seq2[int, error] {
		return iterpipe.MapConcurrent(ctx, src, fn, iterpipe.WithWorkers(3))
	}},
	{"MapConcurrent+Batch", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc) iter.Seq2[int, error] {
		return firsts(iterpipe.Batch(ctx, iterpipe.MapConcurrent(ctx, src, fn, iterpipe.WithWorkers(3)), 1, 0))
	}},
	{"MapConcurrent+MapConcurrent", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc) iter.Seq2[int, error] {
		first := iterpipe.MapConcurrent(ctx, src, fn, iterpipe.WithWorkers(3), iterpipe.WithOrdered(false))
		return iterpipe.MapConcurrent(ctx, first, identity, iterpipe.WithOrdered(false))
	}},
	{"MapConcurrent+Batch+MapConcurrent", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc) iter.Seq2[int, error] {
		batches := iterpipe.Batch(ctx, iterpipe.MapConcurrent(ctx, src, fn, iterpipe.WithWorkers(3)), 1, time.Minute)
		return iterpipe.MapConcurrent(ctx, batches, func(_ context.Context, b []int) (int, error) { return b[0], nil })
	}},
	{"MapConcurrent+TapError+TakeUntilError+Batch", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc) iter.Seq2[int, error] {
		mapped := iterpipe.MapConcurrent(ctx, src, fn, iterpipe.WithWorkers(3))
		return firsts(iterpipe.Batch(ctx, iterpipe.TakeUntilError(iterpipe.TapError(mapped, func(error) {})), 1, 0))
	}},
}

// exits are the ways to leave a loop early, at the first item.
var exits = []struct {
	name string
	loop func(seq iter.Seq2[int, error], cancel func())
}{
	{"break", func(seq iter.Seq2[int, error], _ func()) {
		for range seq {
			synctest.Wait() // until the pipeline has nothing to do but to wait
			break
		}
	}},
	{"panic", func(seq iter.Seq2[int, error], _ func()) {
		for range seq {
			synctest.Wait()
			panic("consumer")
		}
	}},
	{"cancel", func(seq iter.Seq2[int, error], cancel func()) {
		for range seq { // until the sequence ends by itself, after the error
			synctest.Wait()
			cancel()
		}
	}},
	{"cancel and break", func(seq iter.Seq2[int, error], cancel func()) {
		for range seq {
			synctest.Wait()
			cancel()
			break
		}
	}},
}

func forEachPipelineAndExit(t *testing.T, test func(t *testing.T, build pipeline, leave func(iter.Seq2[int, error], func()))) {
	t.Helper()
	for _, p := range pipelines {
		for _, e := range exits {
			t.Run(p.name+"/"+e.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { test(t, p.build, e.loop) })
			})
		}
	}
}

// However the loop is left, all stages have to be canceled at once, not only the
// last one, and the loop must not end before the cleanup in fn.
func TestLoopWaitsForCalls(t *testing.T) {
	forEachPipelineAndExit(t, func(t *testing.T, build pipeline, leave func(iter.Seq2[int, error], func())) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls work
		fn := func(ctx context.Context, n int) (int, error) {
			defer calls.begin()()
			if n > 0 {
				<-ctx.Done()
				time.Sleep(cleanup)
			}
			return n, ctx.Err()
		}
		start := time.Now()
		catch(func() { leave(build(ctx, ints(10), fn), cancel) })
		calls.expectEnded(t, "calls of fn")
		expect(t, "duration", time.Since(start), cleanup)
	})
}

// A panic during the cleanup is late, but there is still a loop to receive it.
func TestLoopReceivesLatePanic(t *testing.T) {
	forEachPipelineAndExit(t, func(t *testing.T, build pipeline, leave func(iter.Seq2[int, error], func())) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fn := func(ctx context.Context, n int) (int, error) {
			if n > 0 {
				<-ctx.Done()
				time.Sleep(cleanup)
				panicInFunction()
			}
			return n, nil
		}
		value := catch(func() { leave(build(ctx, ints(10), fn), cancel) })
		if err, ok := value.(error); !ok || !errors.Is(err, errPanic) {
			t.Errorf("got panic %v, want %q", value, errPanic)
		}
	})
}

// A stage may fail while the stage after it is full, and waits for calls that don't
// return before their context is done. The failure has to get past it. This must
// also work if the stage has an error to deliver at that time, because it has a
// context of its own.
func TestLoopReceivesFailureBeforeFullStage(t *testing.T) {
	type lastStage = func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc, mode iterpipe.MapOption) iter.Seq2[int, error]
	test := func(t *testing.T, last lastStage, mode iterpipe.MapOption, fail func(), canceled bool) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		failing := func(_ context.Context, n int) (int, error) {
			if n == 15 { // more than the stages after it can hold
				time.Sleep(time.Second)
				if canceled {
					cancel()
				}
				time.Sleep(time.Second)
				fail()
			}
			return n, nil
		}
		var calls work
		hanging := func(ctx context.Context, n int) (int, error) {
			defer calls.begin()()
			<-ctx.Done()
			time.Sleep(cleanup)
			return n, ctx.Err()
		}
		first := iterpipe.MapConcurrent(ctx, ints(100), failing, iterpipe.WithWorkers(1), iterpipe.WithBuffer(20))
		start := time.Now()
		got := outcome(func() {
			for v, err := range last(t.Context(), first, hanging, mode) {
				t.Errorf("got the pair %v, %v", v, err)
			}
		})
		calls.expectEnded(t, "calls of the last stage")
		expect(t, "duration", time.Since(start), 2*time.Second+cleanup)
		if err, _ := got.(error); got != "Goexit" && !errors.Is(err, errPanic) {
			t.Errorf("the loop ended with %v, want the failure of the first stage", got)
		}
	}
	for _, last := range []struct {
		name  string
		apply lastStage
	}{
		{"MapConcurrent", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc, mode iterpipe.MapOption) iter.Seq2[int, error] {
			return iterpipe.MapConcurrent(ctx, src, fn, mode, iterpipe.WithWorkers(3))
		}},
		{"Batch+MapConcurrent", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc, mode iterpipe.MapOption) iter.Seq2[int, error] {
			ofBatch := func(ctx context.Context, b []int) (int, error) { return fn(ctx, b[0]) }
			return iterpipe.MapConcurrent(ctx, iterpipe.Batch(ctx, src, 1, 0), ofBatch, mode, iterpipe.WithWorkers(3))
		}},
		{"TapError+TakeUntilError+MapConcurrent", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc, mode iterpipe.MapOption) iter.Seq2[int, error] {
			src = iterpipe.TakeUntilError(iterpipe.TapError(src, func(error) {}))
			return iterpipe.MapConcurrent(ctx, src, fn, mode, iterpipe.WithWorkers(3))
		}},
	} {
		for _, failure := range []struct {
			name string
			fail func()
		}{
			{"panic", func() { panic(errPanic) }},
			{"Goexit", runtime.Goexit},
		} {
			for _, ordered := range []bool{true, false} {
				for _, canceled := range []bool{false, true} {
					name := fmt.Sprintf("%s/%s/ordered=%t/canceled=%t", last.name, failure.name, ordered, canceled)
					t.Run(name, func(t *testing.T) {
						synctest.Test(t, func(t *testing.T) {
							test(t, last.apply, iterpipe.WithOrdered(ordered), failure.fail, canceled)
						})
					})
				}
			}
		}
	}
}

// The end of the loop has to reach a fetch that is in progress as well.
func TestLoopInterruptsFetch(t *testing.T) {
	forEachPipelineAndExit(t, func(t *testing.T, build pipeline, leave func(iter.Seq2[int, error], func())) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls work
		fetch := func(ctx context.Context, page int) ([]int, int, error) {
			defer calls.begin()()
			if page > 1 {
				<-ctx.Done()
				time.Sleep(cleanup)
			}
			return []int{page}, page + 1, ctx.Err()
		}
		start := time.Now()
		catch(func() { leave(build(ctx, iterpipe.Paginate(ctx, 1, fetch), identity), cancel) })
		calls.expectEnded(t, "calls of fetch")
		expect(t, "calls of fetch", calls.started.Load(), 2)
		expect(t, "duration", time.Since(start), cleanup)
	})
}

// A break is not an error. The error of the call that it interrupts is of no
// interest to anyone.
func TestBreakIsNotAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetch := func(ctx context.Context, page int) ([]int, int, error) {
			if page > 1 {
				<-ctx.Done()
			}
			return []int{page}, page + 1, ctx.Err()
		}
		var errs []error
		items := iterpipe.TapError(iterpipe.Paginate(t.Context(), 1, fetch), func(err error) { errs = append(errs, err) })
		for range iterpipe.Batch(t.Context(), items, 1, 0) {
			synctest.Wait()
			break
		}
		expect(t, "errors", errs, nil)
	})
}

// Two loops may run the same stages at the same time, with the same context. If
// one of them ends, the other one must not notice.
func TestLoopsAreIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetch := func(_ context.Context, page int) ([]int, int, error) {
			time.Sleep(time.Second)
			return []int{page}, (page + 1) % 10, nil
		}
		fn := func(ctx context.Context, n int) (int, error) { return n, sleep(ctx, time.Second) }
		mapped := iterpipe.MapConcurrent(t.Context(), iterpipe.Paginate(t.Context(), 1, fetch), fn)
		seq := iterpipe.Batch(t.Context(), mapped, 3, 0)

		type result struct {
			batches [][]int
			err     error
		}
		other := make(chan result)
		go func() {
			batches, err := iterpipe.Collect(seq)
			other <- result{batches, err}
		}()
		for range seq {
			break
		}
		expect(t, "result of the other loop", <-other, result{batches: [][]int{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}}})
	})
}

// sleep waits for d, or until ctx is done.
func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// inEachStage is forEachStage without its search for goroutines.
func inEachStage(t *testing.T, test func(t *testing.T, apply stage)) {
	t.Helper()
	for _, s := range stages {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { test(t, s.apply) })
		})
	}
}

// Once a source from outside the package has been told to end, the loop has to
// wait for it, no matter how it has been told.
func TestLoopWaitsForSource(t *testing.T) {
	type loop func(t *testing.T, ctx context.Context, cancel func(), apply stage, end func())
	for _, tc := range []struct {
		name string
		run  loop
		took time.Duration
	}{
		{"by yield", func(_ *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			src := func(yield func(int, error) bool) {
				defer end()
				for yield(0, nil) {
				}
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				break
			}
		}, cleanup},
		{"by its context", func(_ *testing.T, ctx context.Context, cancel func(), apply stage, end func()) {
			src := func(yield func(int, error) bool) {
				defer end()
				yield(0, nil)
				<-ctx.Done()
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				cancel()
				break
			}
		}, cleanup},
		{"by its context, after the break", func(_ *testing.T, ctx context.Context, cancel func(), apply stage, end func()) {
			src := func(yield func(int, error) bool) {
				defer end()
				yield(0, nil)
				<-ctx.Done()
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				time.AfterFunc(500*time.Millisecond, cancel)
				break
			}
		}, 500*time.Millisecond + cleanup},
		{"by TapError, before Collect leaves the loop", func(_ *testing.T, ctx context.Context, cancel func(), apply stage, end func()) {
			src := func(yield func(int, error) bool) {
				defer end()
				yield(0, errAPI)
				<-ctx.Done()
				time.Sleep(cleanup)
			}
			_, _ = iterpipe.Collect(iterpipe.TapError(apply(ctx, src), func(error) { cancel() }))
		}, cleanup},
		{"by TakeUntilError", func(_ *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			src := func(yield func(int, error) bool) {
				defer end()
				yield(0, errAPI)
				time.Sleep(cleanup)
			}
			for range apply(ctx, iterpipe.TakeUntilError(src)) {
				synctest.Wait()
				break
			}
		}, cleanup},
		{"by the stage that it wraps", func(t *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			var calls work
			fn := func(ctx context.Context, n int) (int, error) {
				defer calls.begin()()
				if n > 0 {
					<-ctx.Done()
				}
				return n, ctx.Err()
			}
			src := func(yield func(int, error) bool) {
				defer end()
				iterpipe.MapConcurrent(ctx, ints(10), fn)(yield)
				calls.expectEnded(t, "calls of fn")
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				break
			}
		}, cleanup},
		{"by a stage that it starts too late", func(t *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			src := func(yield func(int, error) bool) {
				defer end()
				yield(0, nil)
				time.Sleep(500 * time.Millisecond)
				hanging := func(ctx context.Context, _ int) (int, error) {
					t.Error("fn was called after the break")
					<-ctx.Done()
					return 0, ctx.Err()
				}
				iterpipe.MapConcurrent(ctx, ints(10), hanging)(yield)
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				break
			}
		}, 500*time.Millisecond + cleanup},
		{"by a TapError that it starts too late", func(t *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			src := func(yield func(int, error) bool) {
				defer end()
				yield(0, nil)
				time.Sleep(500 * time.Millisecond)
				iterpipe.TapError(untouched(t), func(error) {})(yield)
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				break
			}
		}, 500*time.Millisecond + cleanup},
		{"with a stage before it", func(t *testing.T, ctx context.Context, cancel func(), apply stage, end func()) {
			var calls work
			fn := func(ctx context.Context, n int) (int, error) {
				defer calls.begin()()
				if n > 0 {
					<-ctx.Done()
					time.Sleep(cleanup)
				}
				return n, ctx.Err()
			}
			filter := func(yield func(int, error) bool) {
				defer end()
				for n, err := range iterpipe.MapConcurrent(ctx, ints(10), fn) {
					if n%2 == 0 && !yield(n, err) {
						return
					}
				}
			}
			for range apply(ctx, filter) {
				synctest.Wait()
				cancel()
				break
			}
			calls.expectEnded(t, "calls of fn")
		}, cleanup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inEachStage(t, func(t *testing.T, apply stage) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var source work
				end := source.begin()
				start := time.Now()
				tc.run(t, ctx, cancel, apply, end)
				source.expectEnded(t, "source")
				// Batch/timeout delivers the first item after 100ms.
				if d := time.Since(start); d < tc.took || d > tc.took+100*time.Millisecond {
					t.Errorf("the loop took %v, want %v", d, tc.took)
				}
			})
		})
	}
}

// A stage that has failed needs time to clean up as well. The loop has to wait for
// that even if it is left in the meantime, before the failure has got to it.
func TestLoopWaitsForFailedStage(t *testing.T) {
	inEachStage(t, func(t *testing.T, apply stage) {
		var calls work
		fn := func(ctx context.Context, n int) (int, error) {
			defer calls.begin()()
			switch n {
			case 0:
				return n, nil
			case 1:
				time.Sleep(time.Second)
				panicInFunction()
			}
			<-ctx.Done()
			time.Sleep(cleanup)
			return n, ctx.Err()
		}
		start := time.Now()
		value := catch(func() {
			for range apply(t.Context(), iterpipe.MapConcurrent(t.Context(), ints(10), fn, iterpipe.WithWorkers(3))) {
				time.Sleep(2 * time.Second)
				break
			}
		})
		calls.expectEnded(t, "calls of fn")
		expect(t, "duration", time.Since(start), time.Second+cleanup)
		if err, _ := value.(error); !errors.Is(err, errPanic) {
			t.Errorf("got panic %v, want %q", value, errPanic)
		}
	})
}

// A step from outside the package between two stages cuts the connection. If the
// loop is left without a cancel while this step waits for the stage before it, both
// are left behind after a second, as documented. Then a cancel has to end them.
func TestLoopLeavesFilterBehind(t *testing.T) {
	inEachStage(t, func(t *testing.T, apply stage) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls, filters work
		fn := func(ctx context.Context, n int) (int, error) {
			defer calls.begin()()
			if n > 0 {
				<-ctx.Done()
			}
			return n, ctx.Err()
		}
		filter := func(yield func(int, error) bool) {
			defer filters.begin()()
			for n, err := range iterpipe.MapConcurrent(ctx, ints(10), fn) {
				if n%2 == 0 && !yield(n, err) {
					return
				}
			}
		}
		var left time.Time
		for range apply(ctx, filter) {
			synctest.Wait()
			left = time.Now()
			break
		}
		expect(t, "time to leave the loop", time.Since(left), time.Second)
		expect(t, "filters that have ended", filters.ended.Load(), 0)
		cancel()
		synctest.Wait()
		filters.expectEnded(t, "filter")
		calls.expectEnded(t, "calls of fn")
	})
}

// If fn panics while the source is blocked, nobody can cancel the context of the
// source, because the loop is not over yet. The panic must get through anyway.
func TestMapConcurrentFunctionPanicsWhileSourceBlocks(t *testing.T) {
	fn := func(context.Context, int) (int, error) { panic(errPanic) }
	inEachMode := func(t *testing.T, test func(t *testing.T, mode iterpipe.MapOption)) {
		for _, ordered := range []bool{true, false} {
			t.Run(fmt.Sprintf("ordered=%t", ordered), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { test(t, iterpipe.WithOrdered(ordered)) })
			})
		}
	}
	run := func(t *testing.T, seq iter.Seq2[int, error], took time.Duration) {
		start := time.Now()
		value := catch(func() { _, _ = iterpipe.Collect(seq) })
		if err, ok := value.(error); !ok || !errors.Is(err, errPanic) {
			t.Errorf("got panic %v, want %q", value, errPanic)
		}
		expect(t, "duration", time.Since(start), took)
	}
	t.Run("fetch", func(t *testing.T) {
		inEachMode(t, func(t *testing.T, mode iterpipe.MapOption) {
			var calls work
			fetch := func(ctx context.Context, page int) ([]int, int, error) {
				defer calls.begin()()
				if page > 1 {
					<-ctx.Done()
				}
				return []int{page}, page + 1, ctx.Err()
			}
			run(t, iterpipe.MapConcurrent(t.Context(), iterpipe.Paginate(t.Context(), 1, fetch), fn, mode), 0)
			calls.expectEnded(t, "calls of fetch")
		})
	})
	t.Run("other source", func(t *testing.T) {
		inEachMode(t, func(t *testing.T, mode iterpipe.MapOption) {
			ctx, cancel := context.WithCancel(context.Background())
			ended := make(chan struct{})
			src := func(yield func(int, error) bool) {
				defer close(ended)
				yield(0, nil)
				<-ctx.Done()
			}
			run(t, iterpipe.MapConcurrent(ctx, src, fn, mode), time.Second)
			cancel() // as if it had been deferred
			<-ended
		})
	})
}

// A source that goes on although yield has returned false is broken. That must
// come to light, and not keep the loop from ending.
func TestLoopReportsSourceThatIgnoresYield(t *testing.T) {
	inEachStage(t, func(t *testing.T, apply stage) {
		src := func(yield func(int, error) bool) {
			for {
				yield(0, nil)
			}
		}
		value := catch(func() {
			for range apply(t.Context(), src) {
				break
			}
		})
		err, _ := value.(error)
		if runtimeErr := runtime.Error(nil); !errors.As(err, &runtimeErr) {
			t.Errorf("got panic %v, want the one of the runtime for a range function that continues", value)
		}
	})
}
