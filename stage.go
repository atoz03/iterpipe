package iterpipe

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"runtime/debug"
	"sync"
	"time"
)

// sourceGrace is how long a stage that ends early waits for its source.
//
// A source learns from its next yield that it has to stop, so a stage cannot
// interrupt one that is blocked before that. Waiting for it without a limit
// would turn a break into a hang. Not waiting at all would let a source that is
// merely busy overlap with the code after the loop, which may be about to close
// the rows or the file that the source reads.
const sourceGrace = time.Second

// pair is one element of an iter.Seq2[T, error].
type pair[T any] struct {
	value T
	err   error
}

// concurrent returns the sequence of a stage that works in goroutines.
//
// Each iteration calls start, which launches the goroutines in g and returns
// the function that waits for the next pair. The context that start receives is
// done as soon as the iteration has to end. next must return then, and report
// false, as it does after the last pair.
func concurrent[T any](
	ctx context.Context,
	start func(ctx context.Context, g *group) (next func() (pair[T], bool)),
) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var none T
		if err := contextError(ctx); err != nil {
			yield(none, err)
			return
		}
		inner, cancel := context.WithCancel(ctx)
		g := &group{cancel: cancel, source: make(chan struct{})}
		defer g.stop()
		next := start(inner, g)
		for {
			p, ok := next()
			// Look at ctx before ok. When ctx is done, next reports false as
			// well, and that must not pass for the end of the source.
			if err := contextError(ctx); err != nil {
				yield(none, err)
				return
			}
			if !ok || !yield(p.value, p.err) {
				return
			}
		}
	}
}

// group owns the goroutines of one iteration: one that ranges over the source
// and, for some stages, workers.
type group struct {
	cancel  context.CancelFunc
	source  chan struct{} // closed when the goroutine of the source has ended
	workers sync.WaitGroup

	mu    sync.Mutex
	gone  bool   // stop has returned, so nobody will call raise anymore
	raise func() // repeats the first panic or runtime.Goexit; nil without one
}

// goSource runs f, which ranges over the source, in a goroutine. It must be
// called once per group.
func (g *group) goSource(f func()) {
	go func() {
		defer close(g.source)
		g.guard(f)
	}()
}

// goWorker runs f in a goroutine that ends when the context of the iteration is
// done. Only the consumer, before it waits for the first pair, and other workers
// may call it. That way no worker starts while stop waits for the last one.
func (g *group) goWorker(f func()) {
	g.workers.Go(func() { g.guard(f) })
}

// guard calls f. If f panics, guard ends the iteration and leaves it to stop to
// raise the panic again, in the goroutine of the consumer. It treats
// runtime.Goexit, which t.FailNow uses, in the same way.
func (g *group) guard(f func()) {
	returned := false
	defer func() {
		if returned {
			return
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.gone {
			// The consumer has left this source behind. Without a recover, the
			// panic crashes the program, like any other panic in a goroutine.
			return
		}
		v := recover()
		g.cancel()
		switch {
		case g.raise != nil: // Only the first panic counts.
		case v == nil:
			g.raise = runtime.Goexit
		default:
			p, ok := v.(*panicError) // from a stage further up
			if !ok {
				p = &panicError{value: v, stack: debug.Stack()}
			}
			g.raise = func() { panic(p) }
		}
	}()
	f()
	returned = true
}

// stop ends the iteration. It waits for the workers, whose context is done now,
// and for the source, but for the latter no longer than sourceGrace.
func (g *group) stop() {
	g.cancel()
	grace := time.After(sourceGrace)
	g.workers.Wait()
	select {
	case <-g.source:
	case <-grace:
	}
	g.mu.Lock()
	g.gone = true
	raise := g.raise
	g.mu.Unlock()
	if raise != nil {
		raise()
	}
}

// panicError carries a panic from a goroutine of a stage to the consumer. It
// keeps the stack trace, which would otherwise be lost on the way.
type panicError struct {
	value any
	stack []byte
}

func (e *panicError) Error() string {
	return fmt.Sprintf("%v\n\n%s", e.value, e.stack)
}

// Unwrap returns the value of the panic if it is an error.
func (e *panicError) Unwrap() error {
	err, _ := e.value.(error)
	return err
}

// contextError returns nil as long as ctx is not done. After that it returns an
// error that matches both ctx.Err() and context.Cause(ctx).
func contextError(ctx context.Context) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}
	cause := context.Cause(ctx)
	if errors.Is(cause, err) {
		return cause
	}
	return fmt.Errorf("%w: %w", err, cause)
}

// send passes v to ch. It reports false if ctx is done, even if ch is ready.
func send[T any](ctx context.Context, ch chan<- T, v T) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case ch <- v:
		return true
	case <-ctx.Done():
		return false
	}
}

// receive returns the next value from ch. It reports false if ch is closed or
// if ctx is done, even if ch is ready.
func receive[T any](ctx context.Context, ch <-chan T) (T, bool) {
	var none T
	if ctx.Err() != nil {
		return none, false
	}
	select {
	case v, ok := <-ch:
		return v, ok
	case <-ctx.Done():
		return none, false
	}
}
