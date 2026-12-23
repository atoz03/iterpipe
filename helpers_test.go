package iterpipe_test

import (
	"context"
	"iter"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// bubble runs f with a fake clock. It fails the test if a goroutine that f has
// started is still there when f returns, even if it would end later.
//
// Many tests share plain variables with the source or with fn and read them
// right after the loop. That is on purpose: the race detector then checks that
// the loop has really waited for them.
func bubble(t *testing.T, f func(t *testing.T)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		before := len(goroutines(t))
		f(t)
		synctest.Wait() // for goroutines that are just returning
		if after := goroutines(t); len(after) > before {
			t.Errorf("%d goroutines are left behind. All goroutines of the test:\n\n%s",
				len(after)-before, strings.Join(after, "\n\n"))
		}
	})
}

// goroutines returns the stack traces of all goroutines in the current bubble.
//
// It would be easier to compare runtime.NumGoroutine, but that is not exact: it
// can be off by more than 30 while goroutines end on other threads.
func goroutines(t *testing.T) []string {
	t.Helper()
	buf := make([]byte, 64<<10)
	n := runtime.Stack(buf, true)
	for n == len(buf) {
		buf = make([]byte, 2*len(buf))
		n = runtime.Stack(buf, true)
	}
	stacks := strings.Split(strings.TrimSpace(string(buf[:n])), "\n\n")
	// The current goroutine comes first, with a header that names its bubble:
	//
	//	goroutine 7 [running, synctest bubble 3]:
	header, _, _ := strings.Cut(stacks[0], "\n")
	_, id, ok := strings.Cut(header, ", synctest bubble ")
	if !ok {
		t.Fatalf("no bubble in the header of a stack trace: %s", header)
	}
	return slices.DeleteFunc(stacks, func(stack string) bool {
		header, _, _ := strings.Cut(stack, "\n")
		return !strings.HasSuffix(header, ", synctest bubble "+id)
	})
}

// event is a pair of a sequence and the time of its arrival.
type event[T any] struct {
	at    time.Duration
	value T
	err   error
}

// record ranges over seq and returns all of its pairs.
func record[T any](seq iter.Seq2[T, error]) []event[T] {
	var events []event[T]
	start := time.Now()
	for v, err := range seq {
		events = append(events, event[T]{time.Since(start), v, err})
	}
	return events
}

func expect[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %v\nwant %v", what, got, want)
	}
}

// ints yields 0, 1, 2, ... n-1.
func ints(n int) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		for i := range n {
			if !yield(i, nil) {
				return
			}
		}
	}
}

// pairs yields its arguments. An error becomes a pair with that error.
func pairs(elements ...any) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		for _, e := range elements {
			v, _ := e.(int)
			err, _ := e.(error)
			if !yield(v, err) {
				return
			}
		}
	}
}

// timed yields 0, 1, 2, ... at the given times after its start.
func timed(times ...time.Duration) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		start := time.Now()
		for i, at := range times {
			time.Sleep(time.Until(start.Add(at)))
			if !yield(i, nil) {
				return
			}
		}
	}
}

// untouched is a source that must not be used.
func untouched(t *testing.T) iter.Seq2[int, error] {
	return func(func(int, error) bool) { t.Error("the source was used") }
}

func identity(_ context.Context, n int) (int, error) { return n, nil }

// forward yields the pairs of src, but passes them through a function of its own.
// That is all it takes for the stages before and after it not to recognize each
// other.
func forward(src iter.Seq2[int, error]) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		src(func(n int, err error) bool { return yield(n, err) })
	}
}

// firsts reduces batches to their first item.
func firsts(batches iter.Seq2[[]int, error]) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		for batch, err := range batches {
			var first int
			if len(batch) > 0 {
				first = batch[0]
			}
			if !yield(first, err) {
				return
			}
		}
	}
}
