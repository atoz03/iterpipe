package iterpipe

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// sourceGrace is how long the end of a loop waits for a source that cannot know
// about it: a sequence from outside this package that is busy or blocked between
// two yields, while the context of the stage is not done.
//
// Such a source may be waiting for a cancel that is deferred until after the
// loop. Waiting for it without a limit would turn a break into a deadlock. Not
// waiting at all would let a source that is merely busy overlap with the code
// after the loop, which may be about to close the rows or the file that the
// source reads.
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
		g := newGroup(ctx)
		// Unlink after stop. While this stage waits for its goroutines, the next
		// one has to know that it does.
		defer consumerOf(yield).link(&upstream{g.failed, g.end})()
		defer g.stop()
		next := start(g.ctx, g)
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
	stage    context.Context // the one that the stage was called with
	ctx      context.Context // derived from it, and done when the iteration has to end
	cancel   context.CancelFunc
	source   chan struct{} // closed when the goroutine of the source has ended
	workers  sync.WaitGroup
	upstream atomic.Pointer[upstream] // nil unless the source is a stage as well
	told     atomic.Bool              // the source knows that the iteration has to end

	mu     sync.Mutex
	gone   bool          // stop has returned, so nobody will call raise anymore
	raise  func()        // repeats the first panic or runtime.Goexit; nil without one
	failed chan struct{} // closed when raise is set
}

// upstream is an iteration of a stage, as the stage after it sees it.
type upstream struct {
	failed <-chan struct{} // closed when it has to end with a panic; nil if it never does
	end    func()          // makes it end
}

func newGroup(ctx context.Context) *group {
	g := &group{stage: ctx, source: make(chan struct{}), failed: make(chan struct{})}
	g.ctx, g.cancel = context.WithCancel(ctx)
	return g
}

// goSource runs f, which ranges over the source, in a goroutine, and finish after
// it. It must be called once per group.
//
// finish may wait for the workers. If f panics, guard ends the iteration before
// finish runs, so the context that the workers may be waiting for is done.
func (g *group) goSource(f, finish func()) {
	go func() {
		defer close(g.source)
		defer finish()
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
		defer g.end()
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.gone {
			// The consumer has left this source behind. Without a recover, the
			// panic crashes the program, like any other panic in a goroutine.
			return
		}
		v := recover()
		if g.raise != nil {
			return // Only the first panic counts.
		}
		if v == nil {
			g.raise = runtime.Goexit
		} else {
			p, ok := v.(*panicError) // from a stage further up
			if !ok {
				p = &panicError{value: v, stack: debug.Stack()}
			}
			g.raise = func() { panic(p) }
		}
		close(g.failed)
	}()
	f()
	returned = true
}

// end makes the iteration end, but doesn't wait for that. If the source is a
// stage as well, its iteration ends, too, and so on up to the first stage.
func (g *group) end() {
	g.cancel()
	if u := g.upstream.Load(); u != nil {
		u.end()
		g.told.Store(true)
	}
}

// link makes u the upstream of g. The stage that u belongs to calls link at the
// start of the iteration, and the returned function at the end. If g is nil,
// because the consumer is not a stage, there is nothing to link.
func (g *group) link(u *upstream) (unlink func()) {
	if g == nil {
		return func() {}
	}
	g.upstream.Store(u)
	if g.ctx.Err() != nil { // too late for the call of g.end that caused it
		g.end()
	}
	return func() { g.upstream.Store(nil) }
}

// stop ends the iteration and waits for its goroutines, so that their cleanup
// doesn't overlap with the code after the loop, and a panic in it isn't lost.
//
// There is no time limit for those who know that they have to end. These are the
// workers, whose context is done, and any source that has been told. A source from
// outside this package is supposed to watch the context of the stage, so it also
// knows when that is done. Otherwise it is left behind after sourceGrace.
func (g *group) stop() {
	g.end()
	grace := time.NewTimer(sourceGrace) // It must not add to the time of the workers.
	defer grace.Stop()
	g.workers.Wait()
	select {
	case <-g.source:
	case <-grace.C:
		if g.told.Load() || g.stage.Err() != nil {
			<-g.source
		}
	}
	g.mu.Lock()
	g.gone = true
	raise := g.raise
	g.mu.Unlock()
	if raise != nil {
		raise()
	}
}

// When a loop ends, all stages of the pipeline have to end, not only the last
// one. But a stage doesn't know its neighbors: sequences are plain functions. The
// only connection is the yield that a stage passes to its source, and calling it
// delivers a pair.
//
// Therefore stages get their yield from relay, and a stage that is about to start
// can recognize such a function. It then calls it with an inquiry in place of an
// error. This is not taken for a pair, but answered with the group of the stage
// that consumes the pairs. The rest is up to link.

// inquiry asks a function returned by relay for its group.
type inquiry struct{ consumer *group }

func (*inquiry) Error() string { return "iterpipe: inquiry" }

// relays has the code pointers of all functions that relay has returned. These
// are few, one for each kind of item in the program. Functions with the same code
// pointer run the same code, so whatever has one of these understands an inquiry.
var relays sync.Map

func codePointer(f any) uintptr { return reflect.ValueOf(f).Pointer() }

// relay returns the yield for a source whose pairs end up in g. It passes them to
// yield, and takes note when that tells the source to end.
func relay[T any](g *group, yield func(T, error) bool) func(T, error) bool {
	f := func(v T, err error) bool {
		if q, ok := err.(*inquiry); ok {
			q.consumer = g
			return true
		}
		if yield(v, err) {
			return true
		}
		g.told.Store(true)
		return false
	}
	relays.LoadOrStore(codePointer(f), nil)
	return f
}

// consumerOf returns the group that yield delivers to. It returns nil if yield
// doesn't come from relay, but from a range statement, for example.
func consumerOf[T any](yield func(T, error) bool) *group {
	if _, ok := relays.Load(codePointer(yield)); !ok {
		return nil
	}
	var (
		none T
		q    inquiry
	)
	yield(none, &q)
	return q.consumer
}

// attach returns seq in a form in which a stage can range over it if the pairs
// end up in g. Without a group, that is seq itself.
func attach[T any](g *group, seq iter.Seq2[T, error]) iter.Seq2[T, error] {
	if g == nil {
		return seq
	}
	return func(yield func(T, error) bool) {
		if g.ctx.Err() != nil { // Nobody needs the source anymore.
			g.told.Store(true)
			return
		}
		seq(relay(g, yield))
	}
}

// consume ranges over seq, the source of the stage that g belongs to, and passes
// its pairs to take. ready waits until the stage has room for a pair. It is called
// ahead, so that the source doesn't work on a pair before there is room for it.
//
// ready gives up and reports false when the iteration has to end, but also when
// the source is a stage that has failed. That stage can only raise its panic after
// yield has returned, and what ready waits for may never happen without it. This
// is no reason to end the loop here: a function around the failed stage may
// recover from the panic and yield further pairs. So the wait is made up for then.
func consume[T any](g *group, seq iter.Seq2[T, error], ready func() bool, take func(T, error)) {
	if !ready() {
		return
	}
	for v, err := range attach(g, seq) {
		if ready() { // at once, unless the call ahead has given up
			take(v, err)
			ready()
		}
		if g.ctx.Err() != nil {
			return
		}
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

// send passes v to ch, on behalf of a function that is the ready of consume. So it
// reports false when the iteration has to end, even if ch is ready, and when the
// source is a stage that has failed.
func send[T any](g *group, ch chan<- T, v T) bool {
	if g.ctx.Err() != nil {
		return false
	}
	var failed <-chan struct{}
	if u := g.upstream.Load(); u != nil {
		failed = u.failed
	}
	select {
	case ch <- v:
		return true
	case <-g.ctx.Done():
		return false
	case <-failed:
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
