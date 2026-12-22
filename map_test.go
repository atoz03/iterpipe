package iterpipe_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/atoz03/iterpipe"
)

// inBothModes runs test for ordered and for unordered delivery.
func inBothModes(t *testing.T, test func(t *testing.T, mode iterpipe.MapOption)) {
	t.Helper()
	for _, ordered := range []bool{true, false} {
		t.Run(fmt.Sprintf("ordered=%t", ordered), func(t *testing.T) {
			bubble(t, func(t *testing.T) { test(t, iterpipe.WithOrdered(ordered)) })
		})
	}
}

// sleepSeconds is a function for MapConcurrent that takes as many seconds as the
// item says, and returns it.
func sleepSeconds(ctx context.Context, n int) (int, error) {
	select {
	case <-time.After(time.Duration(n) * time.Second):
		return n, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestMapConcurrentDelivery(t *testing.T) {
	const s = time.Second
	ordered := []event[int]{{at: 3 * s, value: 3}, {at: 3 * s, value: 1}, {at: 5 * s, value: 5}, {at: 5 * s, value: 2}, {at: 5 * s, value: 4}}
	unordered := []event[int]{{at: 1 * s, value: 1}, {at: 2 * s, value: 2}, {at: 3 * s, value: 3}, {at: 4 * s, value: 4}, {at: 5 * s, value: 5}}
	for _, tc := range []struct {
		name string
		opts []iterpipe.MapOption
		want []event[int]
	}{
		{"default", nil, ordered},
		{"ordered", []iterpipe.MapOption{iterpipe.WithOrdered(true)}, ordered},
		{"unordered", []iterpipe.MapOption{iterpipe.WithOrdered(false)}, unordered},
		{"last option counts", []iterpipe.MapOption{iterpipe.WithOrdered(true), nil, iterpipe.WithOrdered(false)}, unordered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				opts := append(tc.opts, iterpipe.WithWorkers(5))
				seq := iterpipe.MapConcurrent(t.Context(), pairs(3, 1, 5, 2, 4), sleepSeconds, opts...)
				expect(t, "pairs", record(seq), tc.want)
			})
		})
	}
}

func TestMapConcurrentWorkers(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		const items = 10
		for _, workers := range []int{1, 3, items, 5 * items} {
			var mu sync.Mutex
			running, peak := 0, 0
			count := func(change int) {
				mu.Lock()
				defer mu.Unlock()
				running += change
				peak = max(peak, running)
			}
			fn := func(context.Context, int) (int, error) {
				count(1)
				defer count(-1)
				time.Sleep(time.Second)
				return 0, nil
			}
			start := time.Now()
			got := record(iterpipe.MapConcurrent(t.Context(), ints(items), fn, mode, iterpipe.WithWorkers(workers)))
			expect(t, "results", len(got), items)
			expect(t, "calls at a time", peak, min(workers, items))
			rounds := (items + workers - 1) / workers
			expect(t, "duration", time.Since(start), time.Duration(rounds)*time.Second)
		}
	})
}

// The stage must not read further ahead than workers and buffer allow, however
// slow the consumer is.
func TestMapConcurrentReadsAhead(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		procs := runtime.GOMAXPROCS(0)
		for _, tc := range []struct {
			opts  []iterpipe.MapOption
			ahead int
		}{
			{[]iterpipe.MapOption{iterpipe.WithWorkers(1), iterpipe.WithBuffer(0)}, 1},
			{[]iterpipe.MapOption{iterpipe.WithWorkers(3), iterpipe.WithBuffer(0)}, 3},
			{[]iterpipe.MapOption{iterpipe.WithWorkers(3), iterpipe.WithBuffer(2)}, 5},
			{[]iterpipe.MapOption{iterpipe.WithWorkers(3)}, 6},
			{nil, 2 * procs},
		} {
			produced := 0
			src := func(yield func(int, error) bool) {
				for produced++; yield(0, nil); produced++ {
				}
			}
			consumed := 0
			for range iterpipe.MapConcurrent(t.Context(), src, identity, append(tc.opts, mode)...) {
				consumed++
				synctest.Wait()
				expect(t, "pairs ahead of the consumer", produced-consumed, tc.ahead)
				if consumed == 5 {
					break
				}
			}
		}
	})
}

// Few items must not start all workers.
func TestMapConcurrentStartsWorkersOnDemand(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		before := len(goroutines(t))
		src := timed(0, 0, time.Minute)
		for range iterpipe.MapConcurrent(t.Context(), src, identity, mode, iterpipe.WithWorkers(1000)) {
			synctest.Wait()
			// The source, one worker for each of the two items, and a spare one.
			if n := len(goroutines(t)) - before; n > 4 {
				t.Fatalf("%d goroutines for 2 items", n)
			}
		}
	})
}

func TestMapConcurrentErrors(t *testing.T) {
	errSource, errFn := errors.New("source"), errors.New("fn")
	fn := func(ctx context.Context, n int) (int, error) {
		if _, err := sleepSeconds(ctx, n); err != nil {
			return 0, err
		}
		if n == 2 {
			return -2, errFn
		}
		return n, nil
	}
	src := pairs(3, errSource, 2, 1, errSource)
	const s = time.Second
	for _, tc := range []struct {
		ordered bool
		want    []event[int]
	}{
		{true, []event[int]{{3 * s, 3, nil}, {3 * s, 0, errSource}, {3 * s, -2, errFn}, {3 * s, 1, nil}, {3 * s, 0, errSource}}},
		{false, []event[int]{{0, 0, errSource}, {0, 0, errSource}, {1 * s, 1, nil}, {2 * s, -2, errFn}, {3 * s, 3, nil}}},
	} {
		t.Run(fmt.Sprintf("ordered=%t", tc.ordered), func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				seq := iterpipe.MapConcurrent(t.Context(), src, fn, iterpipe.WithWorkers(5), iterpipe.WithOrdered(tc.ordered))
				expect(t, "pairs", record(seq), tc.want)
			})
		})
	}
}

// Leaving the loop must cancel the calls in progress and wait for them. The time
// limit for a blocked source doesn't apply to them, and doesn't add to theirs.
func TestMapConcurrentBreak(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		for _, items := range []int{4, 100} {
			ctx, cancel := context.WithCancel(t.Context())
			src := func(yield func(int, error) bool) {
				for i := range items {
					if !yield(i, nil) {
						return
					}
				}
				<-ctx.Done()
			}
			var running atomic.Int64
			fn := func(ctx context.Context, n int) (int, error) {
				running.Add(1)
				defer running.Add(-1)
				if n > 0 {
					<-ctx.Done()
					time.Sleep(5 * time.Second) // cleanup
				}
				return n, nil
			}
			start := time.Now()
			for range iterpipe.MapConcurrent(ctx, src, fn, mode, iterpipe.WithWorkers(3)) {
				synctest.Wait()
				expect(t, "calls in the loop", running.Load(), 3)
				break
			}
			expect(t, "calls after the loop", running.Load(), 0)
			expect(t, "duration", time.Since(start), 5*time.Second)
			cancel()
		}
	})
}

// Items that wait for a worker must not be processed after a cancel.
func TestMapConcurrentCanceledWithWaitingItems(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		var mu sync.Mutex
		var started []int
		fn := func(ctx context.Context, n int) (int, error) {
			mu.Lock()
			started = append(started, n)
			mu.Unlock()
			return sleepSeconds(ctx, 1)
		}
		got := record(iterpipe.MapConcurrent(ctx, ints(100), fn, mode, iterpipe.WithWorkers(1), iterpipe.WithBuffer(10)))
		expect(t, "pairs", got, []event[int]{
			{at: time.Second, value: 1},
			{at: 1500 * time.Millisecond, err: context.DeadlineExceeded},
		})
		expect(t, "items passed to fn", started, []int{0, 1})
	})
}

// The first error of TakeUntilError and Collect has to stop everything before it.
func TestMapConcurrentStopsAtFirstError(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		var completed atomic.Int64
		fn := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				time.Sleep(time.Second)
				return 0, errAPI
			}
			if _, err := sleepSeconds(ctx, 60); err != nil {
				return 0, err
			}
			completed.Add(1)
			return n, nil
		}
		seq := iterpipe.MapConcurrent(t.Context(), ints(100), fn, mode, iterpipe.WithWorkers(4))
		start := time.Now()
		_, err := iterpipe.Collect(seq)
		expect(t, "error", err, errAPI)
		expect(t, "pairs", record(iterpipe.TakeUntilError(seq)), []event[int]{{at: time.Second, err: errAPI}})
		expect(t, "duration", time.Since(start), 2*time.Second)
		expect(t, "completed calls", completed.Load(), 0)
	})
}

func TestMapConcurrentFunctionPanics(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		var running atomic.Int64
		fn := func(ctx context.Context, n int) (int, error) {
			running.Add(1)
			defer running.Add(-1)
			if n == 2 {
				panicInFunction()
			}
			return sleepSeconds(ctx, 60)
		}
		start := time.Now()
		value := catch(func() {
			record(iterpipe.MapConcurrent(t.Context(), ints(100), fn, mode, iterpipe.WithWorkers(4)))
		})
		err, ok := value.(error)
		if !ok || !errors.Is(err, errPanic) || !strings.Contains(err.Error(), "panicInFunction") {
			t.Errorf("got panic %v, want %q with its stack trace", value, errPanic)
		}
		expect(t, "calls after the panic", running.Load(), 0)
		expect(t, "duration", time.Since(start), 0)
	})
}

func panicInFunction() { panic(errPanic) }

// This is what happens when a test calls t.Fatal in fn.
func TestMapConcurrentFunctionCallsGoexit(t *testing.T) {
	inBothModes(t, func(t *testing.T, mode iterpipe.MapOption) {
		fn := func(context.Context, int) (int, error) {
			runtime.Goexit()
			return 0, nil
		}
		returned := false
		go func() {
			record(iterpipe.MapConcurrent(t.Context(), ints(3), fn, mode))
			returned = true
		}()
		synctest.Wait()
		expect(t, "loop ended normally", returned, false)
	})
}
