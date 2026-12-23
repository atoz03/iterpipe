package iterpipe

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// sourceGrace is how long, in total, the end of a loop waits for code that cannot
// know about it: a sequence from outside this package that is busy or blocked
// between two yields, while the context of the stage is not done.
//
// Such a sequence may be waiting for a cancel that is deferred until after the
// loop. Waiting for it without a limit would turn a break into a deadlock. Not
// waiting at all would let a sequence that is merely busy overlap with the code
// after the loop, which may be about to close the rows or the file that the
// sequence reads.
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
		g := newGroup(ctx)
		g.consumer = consumerOf(yield)
		// Leave after stop. While this stage waits for its goroutines, the next one
		// has to know that it does.
		defer g.consumer.enter(&call{end: g.end})()
		if err := contextError(ctx); err != nil {
			yield(none, err)
			return
		}
		if g.consumer == nil {
			g.consumer = sources.current()
		}
		defer g.stop()
		next := start(g.ctx, g)
		for {
			p, ok := next()
			if g.done() {
				ok = false // p may come from a call that this has interrupted.
			}
			// Only now look at ctx, and do that before looking at ok. When ctx is
			// done, so is g, and that must not pass for the end of the source.
			if err := contextError(ctx); err != nil {
				// After a failure there is a panic to raise instead, and the next
				// stage has given up waiting for room for another pair.
				if !g.hasFailed() {
					yield(none, err)
				}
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
	consumer *group        // that of the next stage; nil if there is none, or none to be found
	source   chan struct{} // closed when the goroutine of the source has ended
	workers  sync.WaitGroup

	failures atomic.Int64  // number of stages in the source that have a panic to raise
	alarm    chan struct{} // gets a value when there is one more

	mu     sync.Mutex
	calls  []*call       // the sequences in progress in the goroutine of the source
	turned chan struct{} // gets a value when sourceKnows has changed
	gone   bool          // stop has returned, so nobody will call raise anymore
	raise  func()        // repeats the first panic or runtime.Goexit; nil without one
}

// call is a sequence in progress in the goroutine of a source. The first one is
// the source itself. When a sequence passes its yield on to a stage of this
// package, the call of the stage comes after it, until the stage returns.
//
// So the last call is the one that is running, and all others wait for it. When it
// has to end, that doesn't mean that the one before it knows about that: a stage
// returns to a function from outside this package without giving a reason.
type call struct {
	end  func() // makes the sequence end; nil if only yield can do that
	told bool   // It knows that it has to end.
}

func newGroup(ctx context.Context) *group {
	g := &group{
		stage:  ctx,
		source: make(chan struct{}),
		alarm:  make(chan struct{}, 1),
		turned: make(chan struct{}, 1),
	}
	g.ctx, g.cancel = context.WithCancel(ctx)
	return g
}

// signal wakes up the goroutine that waits for a value from ch, now or the next
// time. ch has room for one value.
func signal(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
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
		sources.run(g, func() { g.guard(f) })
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
//
// The consumer may be blocked in yield at that time, because the next stage has no
// room for another pair. So that stage gets an alarm. This must not happen before
// the context is done. Otherwise the consumer might come back from yield just to
// pass on another pair.
func (g *group) guard(f func()) {
	returned := false
	defer func() {
		if returned {
			return
		}
		g.mu.Lock()
		if g.gone {
			// The consumer has left this source behind. Without a recover, the
			// panic crashes the program, like any other panic in a goroutine.
			g.mu.Unlock()
			return
		}
		v := recover()
		first := g.raise == nil
		if first { // Only the first panic counts.
			g.raise = repeat(v)
		}
		g.mu.Unlock()
		g.end()
		if first && g.consumer != nil {
			g.consumer.failures.Add(1)
			signal(g.consumer.alarm)
		}
	}()
	f()
	returned = true
}

// done reports whether the iteration has to end. A stage that the source calls
// after that has nothing to do anymore. Without a group, there is no telling.
func (g *group) done() bool { return g != nil && g.ctx.Err() != nil }

func (g *group) hasFailed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.raise != nil
}

// end makes the iteration end, but doesn't wait for that. If the source is a
// stage as well, or has called one, its iteration ends, too, and so on up to the
// first stage.
func (g *group) end() {
	g.cancel()
	g.endAfter(nil)
}

// endAfter ends the stages whose calls come after c. If c is nil, these are all.
func (g *group) endAfter(c *call) {
	var ends []func()
	g.change(func() {
		after := c == nil
		for _, other := range g.calls {
			if after && other.end != nil {
				other.told = true
				ends = append(ends, other.end)
			}
			after = after || other == c
		}
	})
	for _, end := range ends {
		end()
	}
}

// enter adds c to the calls of g. A stage does that at the start of an iteration
// if its pairs end up in g, and calls the returned function at the end. If g is
// nil, because the consumer is not a stage, there is nothing to do.
//
// A call only removes itself, and leaves those around it alone. They are still in
// progress when it returns, even if they have got the same yield: the function of
// a Paginate may pass that on to another Paginate.
func (g *group) enter(c *call) (leave func()) {
	if g == nil {
		return func() {}
	}
	g.change(func() { g.calls = append(g.calls, c) })
	if c.end != nil && g.done() {
		// Too late for g.end. The stage ends at once. It doesn't count as told, or
		// else a source that calls one stage after the other would never run out
		// of time.
		c.end()
	}
	return func() {
		g.change(func() {
			g.calls = slices.DeleteFunc(g.calls, func(other *call) bool { return other == c })
		})
	}
}

// tell takes note that the yield that c has got has returned false. The last call
// knows that now, because no other can have called yield. The stages between c and
// the last one have to end as well: they have got the same yield, or one that
// leads to it.
func (g *group) tell(c *call) {
	g.endAfter(c)
	g.change(func() {
		if n := len(g.calls); n > 0 {
			g.calls[n-1].told = true
		}
	})
}

// excuses reports whether c may call yield again after that has returned false,
// because it doesn't know: only a call after c has seen it.
func (g *group) excuses(c *call) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !c.told && slices.Contains(g.calls, c)
}

// change calls f, which changes the calls of g, and lets stop know if that makes a
// difference.
func (g *group) change(f func()) {
	g.mu.Lock()
	before := g.sourceKnows()
	f()
	after := g.sourceKnows()
	g.mu.Unlock()
	if after != before {
		signal(g.turned)
	}
}

// sourceKnows reports whether the code that is running in the goroutine of the
// source has been told to end. This depends on the last call. If there is none, it
// is code of this package. g.mu has to be locked.
func (g *group) sourceKnows() bool {
	n := len(g.calls)
	return n == 0 || g.calls[n-1].told
}

// stop ends the iteration and waits for its goroutines, so that their cleanup
// doesn't overlap with the code after the loop, and a panic in it isn't lost.
//
// There is no time limit for those who know that they have to end. These are the
// workers, whose context is done, and the source while sourceKnows says so. A
// source is also supposed to watch the context of the stage, so it knows when that
// is done. The rest of the time counts against its grace, and when that is used
// up, it is left behind.
func (g *group) stop() {
	g.end()
	// Begin with the source, so that its grace doesn't add to the time of the workers.
	grace := sourceGrace
	g.waitForSource(&grace)
	g.workers.Wait()
	g.waitForSource(&grace) // It may have been told in the meantime.
	g.mu.Lock()
	g.gone = true
	raise := g.raise
	g.mu.Unlock()
	if raise != nil {
		if g.consumer != nil {
			g.consumer.failures.Add(-1)
		}
		raise()
	}
}

// waitForSource waits for the goroutine of the source until that has ended, or
// has used up its grace.
func (g *group) waitForSource(grace *time.Duration) {
	for {
		g.mu.Lock()
		knows := g.sourceKnows()
		g.mu.Unlock()
		knows = knows || g.stage.Err() != nil
		var timeout <-chan time.Time
		if !knows {
			if *grace <= 0 {
				return
			}
			timeout = time.After(*grace)
		}
		start := time.Now()
		select {
		case <-g.source:
			return
		case <-g.turned:
			if !knows {
				*grace -= time.Since(start)
			}
		case <-timeout:
			*grace = 0
		}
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
// that consumes the pairs. The rest is up to enter.

// inquiry asks a function returned by relay for its group.
type inquiry struct{ consumer *group }

func (*inquiry) Error() string { return "iterpipe: inquiry" }

// relays has the code pointers of all functions that relay has returned. These
// are few, one for each kind of item in the program. Functions with the same code
// pointer run the same code, so whatever has one of these understands an inquiry.
var relays sync.Map

func codePointer(f any) uintptr { return reflect.ValueOf(f).Pointer() }

// relay returns the yield for a sequence whose pairs end up in g. It passes them
// to yield, and takes note when that returns false. c is the call of the sequence,
// or that of the stage which ranges over it.
func relay[T any](g *group, c *call, yield func(T, error) bool) func(T, error) bool {
	over := false // yield has returned false
	f := func(v T, err error) bool {
		if q, ok := err.(*inquiry); ok {
			q.consumer = g
			return true
		}
		// Whoever calls yield again after it has returned false makes a mistake,
		// and yield panics. But if only a call further in has seen the false, the
		// ones around it cannot know. They get the same answer.
		if (!over || !g.excuses(c)) && yield(v, err) {
			return true
		}
		over = true
		g.tell(c)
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
// end up in g. c is the call of the stage. Without a group, that is seq itself.
func attach[T any](g *group, c *call, seq iter.Seq2[T, error]) iter.Seq2[T, error] {
	if g == nil {
		return seq
	}
	return func(yield func(T, error) bool) {
		if !g.done() {
			seq(relay(g, c, yield))
		}
	}
}

// consume ranges over seq, the source of the stage that g belongs to, and passes
// its pairs to take. ready waits until the stage has room for a pair, and reports
// false if the iteration has to end before that.
//
// It is also called ahead, so that the source doesn't work on a pair before there
// is room for it. This wait is given up as well when a stage in the source has
// failed. That stage can only raise its panic after yield has returned, and what
// ready waits for may never happen without it. This is no reason to end the loop
// here, or to drop a pair: a function around the failed stage may recover from the
// panic and yield further pairs. So the wait is made up for then.
func consume[T any](g *group, seq iter.Seq2[T, error], ready func(ahead bool) bool, take func(T, error)) {
	if !ready(false) {
		return
	}
	c := new(call)
	defer g.enter(c)()
	for v, err := range attach(g, c, seq) {
		if !ready(false) { // It is, unless the call ahead has given up.
			return
		}
		take(v, err)
		ready(true)
		if g.done() {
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

// repeat returns a function that raises the panic with the value v again. Without
// a value, it was not a panic, but runtime.Goexit.
func repeat(v any) func() {
	if v == nil {
		return runtime.Goexit
	}
	p, ok := v.(*panicError) // from a stage further up
	if !ok {
		p = &panicError{value: v, stack: debug.Stack()}
	}
	return func() { panic(p) }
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
// reports false when the iteration has to end, even if ch is ready, and ahead of a
// pair also when a stage in the source has failed.
func send[T any](g *group, ch chan<- T, v T, ahead bool) bool {
	for !g.done() && (!ahead || g.failures.Load() == 0) {
		select {
		case ch <- v:
			return true
		case <-g.ctx.Done():
		case <-g.alarm:
		}
	}
	return false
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
