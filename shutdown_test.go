package iterpipe_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"slices"
	"sync"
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

// A stage may fail while the stage after it is full, and waits for calls that
// don't return before their context is done. The failure has to get past it,
// whatever is between the two. This must also work if the stage has an error to
// deliver at that time, because it has a context of its own.
func TestLoopReceivesFailureBeforeFullStage(t *testing.T) {
	type lastStage = func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc, mode iterpipe.MapOption) iter.Seq2[int, error]
	test := func(t *testing.T, last lastStage, mode iterpipe.MapOption, inSource bool, fail func(), canceled bool) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		failAt := func(n int) {
			if n == 15 { // more than the stages after it can hold
				time.Sleep(time.Second)
				if canceled {
					cancel()
				}
				time.Sleep(time.Second)
				fail()
			}
		}
		src := func(yield func(int, error) bool) {
			for n := range 100 {
				if inSource {
					failAt(n)
				}
				if !yield(n, nil) {
					return
				}
			}
		}
		fn := func(_ context.Context, n int) (int, error) {
			if !inSource {
				failAt(n)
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
		first := iterpipe.MapConcurrent(ctx, src, fn, iterpipe.WithWorkers(1), iterpipe.WithBuffer(20))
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
	// after returns a last stage with some steps before it.
	after := func(steps ...func(iter.Seq2[int, error]) iter.Seq2[int, error]) lastStage {
		return func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc, mode iterpipe.MapOption) iter.Seq2[int, error] {
			for _, step := range steps {
				src = step(src)
			}
			return iterpipe.MapConcurrent(ctx, src, fn, mode, iterpipe.WithWorkers(3))
		}
	}
	tapError := func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return iterpipe.TapError(src, func(error) {})
	}
	batch := func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return firsts(iterpipe.Batch(context.Background(), src, 1, 0))
	}
	even := func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			for n, err := range src {
				if n%2 == 0 && !yield(n, err) {
					return
				}
			}
		}
	}
	// deep uses src far down in the stack.
	deep := func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			var dive func(depth int)
			dive = func(depth int) {
				if depth == 0 {
					forward(src)(yield)
					return
				}
				dive(depth - 1)
			}
			dive(1000)
		}
	}
	for _, last := range []struct {
		name  string
		apply lastStage
	}{
		{"MapConcurrent", after()},
		{"Batch+MapConcurrent", func(ctx context.Context, src iter.Seq2[int, error], fn mapFunc, mode iterpipe.MapOption) iter.Seq2[int, error] {
			ofBatch := func(ctx context.Context, b []int) (int, error) { return fn(ctx, b[0]) }
			return iterpipe.MapConcurrent(ctx, iterpipe.Batch(ctx, src, 1, 0), ofBatch, mode, iterpipe.WithWorkers(3))
		}},
		{"TapError+TakeUntilError+MapConcurrent", after(tapError, iterpipe.TakeUntilError[int])},
		{"function+MapConcurrent", after(forward)},
		{"filter+MapConcurrent", after(even)},
		{"function+TapError+function+MapConcurrent", after(forward, tapError, forward)},
		{"function+Batch+function+MapConcurrent", after(forward, batch, forward)},
		{"function deep in the stack+MapConcurrent", after(deep)},
	} {
		for _, failure := range []struct {
			name     string
			inSource bool
			fail     func()
		}{
			{"panic", false, func() { panic(errPanic) }},
			{"Goexit", false, runtime.Goexit},
			{"panic in the source", true, func() { panic(errPanic) }},
			{"Goexit in the source", true, runtime.Goexit},
		} {
			for _, ordered := range []bool{true, false} {
				for _, canceled := range []bool{false, true} {
					name := fmt.Sprintf("%s/%s/ordered=%t/canceled=%t", last.name, failure.name, ordered, canceled)
					t.Run(name, func(t *testing.T) {
						synctest.Test(t, func(t *testing.T) {
							test(t, last.apply, iterpipe.WithOrdered(ordered), failure.inSource, failure.fail, canceled)
						})
					})
				}
			}
		}
	}
}

// The failure of a stage only concerns the loop that it belongs to. Others that
// run at the same time go on, and don't read further ahead than they should.
func TestFailureStaysInItsLoop(t *testing.T) {
	const (
		loops    = 100
		rounds   = 3
		deadline = time.Hour
	)
	synctest.Test(t, func(t *testing.T) {
		var wg sync.WaitGroup
		for i := range loops {
			wg.Go(func() {
				for round := range rounds {
					ctx, cancel := context.WithTimeout(t.Context(), deadline)
					failure := fmt.Errorf("loop %d, round %d", i, round)
					fn := func(_ context.Context, n int) (int, error) {
						if n == 15 && i%2 == 0 {
							time.Sleep(time.Duration(1+i) * time.Second)
							panic(failure)
						}
						return n, nil
					}
					yielded := 0
					count := func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
						return func(yield func(int, error) bool) {
							src(func(n int, err error) bool {
								yielded++
								return yield(n, err)
							})
						}
					}
					hanging := func(ctx context.Context, n int) (int, error) {
						<-ctx.Done()
						return n, ctx.Err()
					}
					first := iterpipe.MapConcurrent(ctx, ints(100), fn, iterpipe.WithWorkers(1), iterpipe.WithBuffer(20))
					start := time.Now()
					var last error
					value := catch(func() {
						_, last = iterpipe.Collect(iterpipe.MapConcurrent(ctx, count(first), hanging,
							iterpipe.WithWorkers(2), iterpipe.WithBuffer(3)))
					})
					if i%2 == 0 {
						if err, _ := value.(error); !errors.Is(err, failure) {
							t.Errorf("%v: got panic %v, want its own", failure, value)
						}
						expect(t, "duration", time.Since(start), time.Duration(1+i)*time.Second)
					} else {
						expect(t, "panic", value, nil)
						expect(t, "error", last, context.DeadlineExceeded)
						expect(t, "duration", time.Since(start), deadline)
					}
					expect(t, "pairs that the last stage has asked for", yielded, 5)
					cancel()
				}
			})
		}
		wg.Wait()
	})
}

// A step from outside the package may put the failure off, as documented: if it
// needs room for several pairs before it gets back to the stage that has failed,
// or if it has that stage run in another goroutine. The failure still gets through
// when the context is done.
func TestLoopReceivesFailureLate(t *testing.T) {
	for _, step := range []struct {
		name  string
		apply func(iter.Seq2[int, error]) iter.Seq2[int, error]
	}{
		{"several pairs for each one", func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
			return func(yield func(int, error) bool) {
				for n, err := range src {
					for range 5 {
						if !yield(n, err) {
							return
						}
					}
				}
			}
		}},
		{"another goroutine", func(src iter.Seq2[int, error]) iter.Seq2[int, error] {
			return func(yield func(int, error) bool) {
				next, stop := iter.Pull2(src)
				defer stop()
				for {
					n, err, ok := next()
					if !ok || !yield(n, err) {
						return
					}
				}
			}
		}},
	} {
		t.Run(step.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				fn := func(_ context.Context, n int) (int, error) {
					if n == 15 {
						time.Sleep(time.Second)
						panicInFunction()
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
				first := iterpipe.MapConcurrent(ctx, ints(100), fn, iterpipe.WithWorkers(1), iterpipe.WithBuffer(20))
				start := time.Now()
				value := catch(func() {
					for range iterpipe.MapConcurrent(ctx, step.apply(first), hanging, iterpipe.WithWorkers(3)) {
					}
				})
				calls.expectEnded(t, "calls of the last stage")
				expect(t, "duration", time.Since(start), time.Minute+cleanup)
				if err, _ := value.(error); !errors.Is(err, errPanic) {
					t.Errorf("got panic %v, want %q", value, errPanic)
				}
			})
		})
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
// wait for it, no matter how it has been told. The same goes for a stage that the
// source has called. All other time that a source takes is limited, but here it
// stays within that limit.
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
		{"during the call of a stage", func(t *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			var calls work
			fn := func(ctx context.Context, n int) (int, error) {
				defer calls.begin()()
				if n > 0 {
					<-ctx.Done()
					time.Sleep(cleanup)
				}
				return n, ctx.Err()
			}
			src := func(yield func(int, error) bool) {
				defer end()
				iterpipe.MapConcurrent(ctx, ints(10), fn)(yield)
				calls.expectEnded(t, "calls of fn")
				time.Sleep(500 * time.Millisecond)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				break
			}
		}, cleanup + 500*time.Millisecond},
		{"by yield, after the call of a stage", func(_ *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			fetch := func(ctx context.Context, page int) ([]int, int, error) {
				if page > 1 {
					<-ctx.Done()
				}
				return []int{page}, page + 1, ctx.Err()
			}
			src := func(yield func(int, error) bool) {
				defer end()
				iterpipe.Paginate(ctx, 1, fetch)(yield)
				time.Sleep(500 * time.Millisecond)
				for yield(0, nil) {
				}
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				break
			}
		}, 500*time.Millisecond + cleanup},
		// The stage in the source gets the false, and returns without a word. So the
		// source yields once more, gets it as well, and knows.
		{"by yield, after a stage has got its answer", func(_ *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			endless := func(yield func(int, error) bool) {
				for yield(0, nil) {
				}
			}
			src := func(yield func(int, error) bool) {
				defer end()
				iterpipe.TapError(endless, func(error) {})(yield)
				time.Sleep(500 * time.Millisecond)
				for yield(0, nil) {
				}
				time.Sleep(cleanup)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				break
			}
		}, 500*time.Millisecond + cleanup},
		{"with calls of stages that come too late", func(t *testing.T, ctx context.Context, _ func(), apply stage, end func()) {
			fetch := func(context.Context, int) ([]int, int, error) {
				t.Error("fetch was called after the break")
				return nil, 0, nil
			}
			values := func(func(int) bool) { t.Error("the source of FromSeq was used after the break") }
			src := func(yield func(int, error) bool) {
				defer end()
				yield(0, nil)
				time.Sleep(500 * time.Millisecond)
				iterpipe.Paginate(ctx, 1, fetch)(yield)
				iterpipe.MapConcurrent(ctx, untouched(t), identity)(yield)
				iterpipe.TapError(untouched(t), func(error) {})(yield)
				iterpipe.TakeUntilError(untouched(t))(yield)
				iterpipe.FromSeq(values)(yield)
				time.Sleep(400 * time.Millisecond)
			}
			for range apply(ctx, src) {
				synctest.Wait()
				break
			}
		}, 900 * time.Millisecond},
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

// A source may pass its yield on to a stage. When the loop ends, that stage is
// told, and the loop waits for it. But once it has returned, the source is on its
// own. It hasn't been told anything, and may wait for a cancel that is deferred
// until after the loop. To wait for the source as well would then be a deadlock.
func TestLoopLeavesSourceAfterItsStage(t *testing.T) {
	// These need cleanup after they have been told: fetch by its context, and the
	// other two by yield.
	fetch := func(ctx context.Context, page int) ([]int, int, error) {
		if page > 1 {
			<-ctx.Done()
			time.Sleep(cleanup)
		}
		return []int{page}, page + 1, ctx.Err()
	}
	endless := func(yield func(int, error) bool) {
		for yield(0, nil) {
		}
		time.Sleep(cleanup)
	}
	endlessValues := func(yield func(int) bool) {
		for yield(0) {
		}
		time.Sleep(cleanup)
	}
	ignore := func(error) {}
	for _, called := range []struct {
		name string
		seq  func(ctx context.Context) iter.Seq2[int, error]
	}{
		{"Paginate", func(ctx context.Context) iter.Seq2[int, error] {
			return iterpipe.Paginate(ctx, 1, fetch)
		}},
		{"MapConcurrent of Paginate", func(ctx context.Context) iter.Seq2[int, error] {
			return iterpipe.MapConcurrent(ctx, iterpipe.Paginate(ctx, 1, fetch), identity)
		}},
		{"TapError of Paginate", func(ctx context.Context) iter.Seq2[int, error] {
			return iterpipe.TapError(iterpipe.Paginate(ctx, 1, fetch), ignore)
		}},
		{"TakeUntilError of Paginate", func(ctx context.Context) iter.Seq2[int, error] {
			return iterpipe.TakeUntilError(iterpipe.Paginate(ctx, 1, fetch))
		}},
		{"MapConcurrent", func(ctx context.Context) iter.Seq2[int, error] {
			return iterpipe.MapConcurrent(ctx, endless, identity)
		}},
		{"TapError", func(context.Context) iter.Seq2[int, error] {
			return iterpipe.TapError(endless, ignore)
		}},
		{"TakeUntilError", func(context.Context) iter.Seq2[int, error] {
			return iterpipe.TakeUntilError(endless)
		}},
		{"FromSeq", func(context.Context) iter.Seq2[int, error] {
			return iterpipe.FromSeq(endlessValues)
		}},
	} {
		t.Run(called.name, func(t *testing.T) {
			inEachStage(t, func(t *testing.T, apply stage) {
				var source work
				var left time.Time
				consumer := func() {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					src := func(yield func(int, error) bool) {
						defer source.begin()()
						called.seq(ctx)(yield)
						<-ctx.Done()
					}
					for range apply(ctx, src) {
						synctest.Wait()
						left = time.Now()
						break
					}
				}
				consumer()
				expect(t, "time to leave the loop", time.Since(left), cleanup+time.Second)
				synctest.Wait()
				source.expectEnded(t, "source")
			})
		})
	}
}

// A source that hasn't been told gets one second in total. That doesn't begin anew
// with every stage that it calls. The time in which the running code has been told
// doesn't count.
func TestLoopLeavesSourceAfterOneSecondInTotal(t *testing.T) {
	const interval = 300 * time.Millisecond
	fetch := func(ctx context.Context, page int) ([]int, int, error) {
		if page > 1 {
			<-ctx.Done()
			time.Sleep(cleanup)
		}
		return []int{page}, page + 1, ctx.Err()
	}
	for _, tc := range []struct {
		name string
		src  func(ctx context.Context, yield func(int, error) bool)
		took time.Duration
	}{
		{"calls a stage again and again", func(ctx context.Context, yield func(int, error) bool) {
			for ctx.Err() == nil {
				iterpipe.Paginate(ctx, 1, fetch)(yield)
				time.Sleep(interval)
			}
		}, cleanup + time.Second},
		{"is busy inside of a stage, and blocked after it", func(ctx context.Context, yield func(int, error) bool) {
			busy := func(yield func(int, error) bool) {
				for yield(0, nil) {
					time.Sleep(interval)
				}
				time.Sleep(cleanup)
			}
			iterpipe.TakeUntilError(busy)(yield)
			<-ctx.Done()
		}, cleanup + time.Second},
		// Here the fetch has been told, but not the source that it calls.
		{"is called by a stage", func(ctx context.Context, yield func(int, error) bool) {
			blocked := func(yield func(int, error) bool) {
				yield(0, nil)
				<-ctx.Done()
			}
			fetch := func(fetchCtx context.Context, _ int) ([]int, int, error) {
				iterpipe.TapError(blocked, func(error) {})(yield)
				return nil, 0, fetchCtx.Err()
			}
			iterpipe.Paginate(ctx, 1, fetch)(yield)
		}, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inEachStage(t, func(t *testing.T, apply stage) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var source work
				src := func(yield func(int, error) bool) {
					defer source.begin()()
					tc.src(ctx, yield)
				}
				var left time.Time
				for range apply(ctx, src) {
					// Before the break, the source has to be in the middle of an interval,
					// or blocked.
					synctest.Wait()
					left = time.Now()
					break
				}
				expect(t, "time to leave the loop", time.Since(left), tc.took)
				expect(t, "sources that have ended", source.ended.Load(), 0)
				cancel()
				time.Sleep(interval)
				synctest.Wait()
				source.expectEnded(t, "source")
			})
		})
	}
}

// A source may also call stages without a pause, so that it is nearly always in the
// middle of one. This takes real time, because a fake clock would stand still.
func TestLoopLeavesSpinningSource(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	onePage := func(context.Context, int) ([]int, int, error) { return []int{0}, 0, nil }
	called := []iter.Seq2[int, error]{
		iterpipe.Paginate(ctx, 1, onePage),
		iterpipe.MapConcurrent(ctx, ints(1), identity),
		iterpipe.TapError(ints(1), func(error) {}),
		iterpipe.TakeUntilError(ints(1)),
		iterpipe.FromSeq(slices.Values([]int{0})),
	}
	ended := make(chan struct{})
	src := func(yield func(int, error) bool) {
		defer close(ended)
		for ctx.Err() == nil {
			for _, seq := range called {
				seq(yield)
			}
		}
	}
	var left time.Time
	for range iterpipe.MapConcurrent(ctx, src, identity) {
		left = time.Now()
		break
	}
	// The upper limit is generous, for the sake of slow machines.
	if d := time.Since(left); d < time.Second || d > 3*time.Second {
		t.Errorf("it took %v to leave the loop, want 1s", d)
	}
	cancel()
	<-ended
}

// While the loop waits for the calls of fn, a source that has used up its second
// may find out after all. From then on, the loop waits for it, too.
func TestMapConcurrentWaitsForSourceAfterCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn := func(ctx context.Context, n int) (int, error) {
			if n > 0 {
				<-ctx.Done()
				time.Sleep(cleanup)
			}
			return n, ctx.Err()
		}
		var source work
		src := func(yield func(int, error) bool) {
			defer source.begin()()
			yield(0, nil)
			yield(1, nil)
			time.Sleep(cleanup - time.Second)
			yield(2, nil)
			time.Sleep(cleanup)
		}
		start := time.Now()
		for range iterpipe.MapConcurrent(t.Context(), src, fn) {
			synctest.Wait()
			break
		}
		source.expectEnded(t, "source")
		expect(t, "duration", time.Since(start), 2*cleanup-time.Second)
	})
}

// The fetch of a Paginate may pass the yield that the Paginate has got on to
// another stage. When that one has returned, the Paginate is still in progress, and
// must not be forgotten. It has to learn of the end of the loop like any other.
func TestLoopInterruptsFetchAroundStage(t *testing.T) {
	// around yields the pairs of inner in the middle of a fetch, which then waits
	// for its context.
	around := func(ctx context.Context, calls *work, inner iter.Seq2[int, error]) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			fetch := func(ctx context.Context, _ int) ([]int, int, error) {
				defer calls.begin()()
				inner(yield)
				<-ctx.Done()
				time.Sleep(cleanup)
				return nil, 0, ctx.Err()
			}
			iterpipe.Paginate(ctx, 1, fetch)(yield)
		}
	}
	// overlapping does the same, but the inner stage has begun before the outer one.
	// It runs in a coroutine, and stops in the middle of its own fetch until the outer
	// one is in progress.
	overlapping := func(ctx context.Context, calls *work) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			resume, stop := iter.Pull(func(pause func(struct{}) bool) {
				iterpipe.Paginate(ctx, 1, func(context.Context, int) ([]int, int, error) {
					pause(struct{}{})
					return []int{7}, 0, nil
				})(yield)
			})
			defer stop()
			resume()
			around(ctx, calls, func(func(int, error) bool) { resume() })(yield)
		}
	}
	onePage := func(context.Context, int) ([]int, int, error) { return []int{7}, 0, nil }
	manyPages := func(_ context.Context, page int) ([]int, int, error) { return []int{7}, page + 1, nil }
	failure := func(context.Context, int) ([]int, int, error) { return nil, 0, errAPI }

	for _, tc := range []struct {
		name string
		run  func(ctx context.Context, cancel func(), apply stage, calls *work) error
		want error
	}{
		{"break", func(ctx context.Context, _ func(), apply stage, calls *work) error {
			for _, err := range apply(ctx, around(ctx, calls, iterpipe.Paginate(ctx, 1, onePage))) {
				synctest.Wait()
				return err
			}
			return nil
		}, nil},
		{"break, overlapping stages", func(ctx context.Context, _ func(), apply stage, calls *work) error {
			for _, err := range apply(ctx, overlapping(ctx, calls)) {
				synctest.Wait()
				return err
			}
			return nil
		}, nil},
		{"cancel", func(ctx context.Context, cancel func(), apply stage, calls *work) error {
			return drain(apply(ctx, around(ctx, calls, iterpipe.Paginate(ctx, 1, onePage))), cancel)
		}, context.Canceled},
		// Here the inner stage is the one that gets to know from yield that it is
		// over. The outer one doesn't, and still has an error to report.
		{"cancel while the inner stage yields", func(ctx context.Context, cancel func(), apply stage, calls *work) error {
			return drain(apply(ctx, around(ctx, calls, iterpipe.Paginate(ctx, 1, manyPages))), cancel)
		}, context.Canceled},
		{"TakeUntilError", func(ctx context.Context, _ func(), apply stage, calls *work) error {
			return drain(apply(ctx, iterpipe.TakeUntilError(around(ctx, calls, iterpipe.Paginate(ctx, 1, failure)))), nil)
		}, errAPI},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inEachStage(t, func(t *testing.T, apply stage) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var calls work
				start := time.Now()
				err := tc.run(ctx, cancel, apply, &calls)
				calls.expectEnded(t, "calls of the outer fetch")
				expect(t, "error", err, tc.want)
				// Batch/timeout delivers the first item after 100ms.
				if d := time.Since(start); d < cleanup || d > cleanup+100*time.Millisecond {
					t.Errorf("the loop took %v, want %v", d, cleanup)
				}
			})
		})
	}
}

// drain ranges over seq until that ends by itself, and returns all errors. If first
// is not nil, drain calls it at the first pair.
func drain(seq iter.Seq2[int, error], first func()) error {
	var errs []error
	for _, err := range seq {
		if first != nil {
			synctest.Wait()
			first()
			first = nil
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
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
	fn := func(context.Context, int) (int, error) {
		synctest.Wait() // until the source is blocked
		panic(errPanic)
	}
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
		expectMisuse(t, func() {
			for range apply(t.Context(), src) {
				break
			}
		})
	})
}

// A source that calls yield after it has returned is broken as well. This has to
// come to light even if the source has passed yield on to a stage, and hasn't seen
// the false itself.
func TestLoopReportsYieldAfterReturn(t *testing.T) {
	inEachStage(t, func(t *testing.T, apply stage) {
		var saved func(int, error) bool
		endless := func(yield func(int, error) bool) {
			for yield(0, nil) {
			}
		}
		src := func(yield func(int, error) bool) {
			saved = yield
			iterpipe.TapError(endless, func(error) {})(yield)
		}
		for range apply(t.Context(), src) {
			synctest.Wait()
			break
		}
		expectMisuse(t, func() { saved(0, nil) })
	})
}

// expectMisuse fails the test if f doesn't panic like a range statement whose
// function continues after the end of the loop.
func expectMisuse(t *testing.T, f func()) {
	t.Helper()
	value := catch(f)
	err, _ := value.(error)
	if runtimeErr := runtime.Error(nil); !errors.As(err, &runtimeErr) {
		t.Errorf("got panic %v, want the one of the runtime for a range function that continues", value)
	}
}
