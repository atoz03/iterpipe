// Package iterpipe provides pipeline stages for server-side I/O on top of
// iter.Seq2[T, error]: reading paginated APIs, mapping items concurrently, and
// batching them by size and time.
//
// A pipeline is a chain of sequences. Each stage takes the sequence before it
// as its source and returns a new one:
//
//	ids := iterpipe.Paginate(ctx, "", listUserIDs)
//	users := iterpipe.MapConcurrent(ctx, ids, getUser, iterpipe.WithWorkers(8))
//	for batch, err := range iterpipe.Batch(ctx, users, 100, time.Second) {
//		...
//	}
//
// Sequences are lazy. Nothing runs until a range statement asks for the first
// pair, and every range statement runs the pipeline from the start again, as
// far as the original source allows that.
//
// # Errors
//
// A pair with a nil error is an item. A pair with a non-nil error reports a
// failure, and the value next to it should be ignored.
//
// Errors are elements of the sequence and don't end it. [MapConcurrent] and
// [Batch] pass on the errors of their source and continue with the next pair,
// so one bad item doesn't cost the others. The consumer decides when to stop:
// by leaving the loop, with [TakeUntilError], or with [Collect]. Only
// [Paginate] ends after an error, because it has no cursor to continue from.
//
// A consumer that goes on after an error should do so only if it knows that the
// error concerns a single item. Any other error may be the last pair of a
// sequence that has been cut short.
//
// Invalid arguments, such as a batch size of zero, don't cause a panic. They
// are reported as the only pair of the sequence, with an error that matches
// [ErrInvalidArgument].
//
// # Cancellation
//
// [Paginate], [MapConcurrent] and [Batch] take a context. Once it is done, they
// yield no more items. A sequence that is cut short this way ends with one last
// pair, whose error matches both ctx.Err() and context.Cause(ctx). So a sequence
// that ends without an error is complete.
//
// The other stages don't wait for anything but their source, and need no
// context for that reason: they pass on the last error and end with the source.
//
// # Goroutines
//
// [MapConcurrent] and [Batch] run their source in a goroutine of its own, and
// therefore concurrently with the body of the loop. All goroutines of a pipeline
// belong to the loop that ranges over it, and so do the calls of the functions
// passed to its stages.
//
// When the loop ends, be it with the last pair or through a break, a return, a
// panic or a done context, the stages cancel the contexts of these calls, stop
// their sources, and wait until all of them have returned, however long their
// cleanup takes. So the code after the loop can release what the pipeline has
// used. If the loop ends early, the pairs that the stages have read ahead are
// dropped.
//
// If the context is done, the consumer gets the error at once, even if a cleanup
// is still in progress. The loop waits for that when it ends.
//
// A function that doesn't return when its context is done holds up the end of
// the loop. There is no time limit, because the stage cannot tell whether the
// function ignores the context or is cleaning up.
//
// A panic in the source or in a function passed to a stage is raised again in
// the goroutine that runs the loop. Its value is then an error that contains the
// original stack trace and, if the original value was an error, wraps it.
//
// On its way, the panic passes through the stages after it. It doesn't wait until
// they have room for another pair, even if there are functions from outside this
// package in between. But such a function can put it off:
//
//   - A function that yields several pairs for each one that it takes only gets
//     back to the failed stage when there is room for the rest of them.
//   - A function that runs the failed stage in another goroutine, as [iter.Pull2]
//     does, only notices the panic when it asks for the next pair, and for that
//     there has to be room, too.
//
// If the stage after such a function is full, and its calls don't return before
// their context is done, the panic has to wait for that. So use a context with a
// deadline there.
//
// # Sources of your own
//
// Any sequence can be the source of a stage. For the promises above, it has to
// stick to these rules:
//
//   - It returns when yield reports false. If yield is called by another function
//     of yours, such as a closure around it, that has to let the source know.
//   - Wherever it may block, it watches the context that the stages after it use,
//     and returns when that is done. A source that ignores the context holds up
//     the end of the loop like a function does.
//   - Its items stay valid after yield has returned, because the stages read
//     ahead. A source that reuses memory yields copies.
//
// If a blocking call doesn't take a context, let the end of the context interrupt
// it in another way:
//
//	stop := context.AfterFunc(ctx, func() { conn.Close() })
//	defer stop()
//
// If nothing can interrupt the call, make it in a goroutine of your own, and wait
// for its result or the end of the context, whichever comes first. That goroutine
// is then yours to look after.
//
// Leaving the loop doesn't end the context by itself. The stages of this package
// tell each other when they directly follow one another, and [Paginate] cancels
// the context of the fetch in progress. But a sequence of your own only finds out
// when it yields the next time. Until then it has one second in total, be it busy
// or blocked, unless the context is done. After that, the stage leaves it behind.
// Waiting longer could be a deadlock: the source may need the very cancel that is
// deferred until after the loop.
//
// This also applies to a step of your own between two stages, such as a filter.
// The stages before it only find out through it, and are left behind together with
// it.
//
// And it applies to a sequence that passes its yield on to a stage, as in
//
//	Paginate(ctx, start, fetch)(yield)
//
// That stage is told, and the loop waits for it without a time limit. But it
// returns as it does after its last pair, so the sequence doesn't find out by that.
// What it does next counts toward its second.
//
// What is left behind goes on until it yields or its context is done. Until then
// it may overlap with the code after the loop, and if it panics, the program
// crashes, as no loop is there anymore to receive the panic. To rule this out,
// cancel the context before you leave the loop:
//
//	ctx, cancel := context.WithCancel(ctx)
//	defer cancel()
//	for batch, err := range iterpipe.Batch(ctx, readLines(ctx, conn), 100, time.Second) {
//		if err != nil {
//			cancel() // now the loop waits for readLines, however long that takes
//			return err
//		}
//		...
//	}
//
// [Collect] leaves the loop at the first error, too. To cancel the context before
// that, pass it the sequence TapError(seq, func(error) { cancel() }). If the loop
// ends because a function passed to a stage has panicked, the context is not done
// either, and a blocked source is left behind after a second.
package iterpipe

import (
	"errors"
	"fmt"
	"iter"
)

// ErrInvalidArgument is matched by the error of a stage that was called with an
// argument it cannot work with: a nil context, source or function, or a number
// that is out of range. Such a stage yields only this error and leaves its source
// alone.
var ErrInvalidArgument = errors.New("iterpipe: invalid argument")

// invalid returns the sequence of a stage that was called with an invalid
// argument.
func invalid[T any](format string, args ...any) iter.Seq2[T, error] {
	err := fmt.Errorf("%w: %s", ErrInvalidArgument, fmt.Sprintf(format, args...))
	return func(yield func(T, error) bool) {
		defer consumerOf(yield).enter(new(call))()
		var none T
		yield(none, err)
	}
}

// FromSeq turns a sequence that cannot fail into the source of a pipeline. It
// pairs every value with a nil error.
//
// It is meant for sequences that don't block, like that of [slices.Values]. One
// that may block, such as a loop over a channel, has to watch a context, and needs
// a way to report its end. Write that as an iter.Seq2 instead, following the rules
// for sources in the package documentation.
func FromSeq[T any](seq iter.Seq[T]) iter.Seq2[T, error] {
	if seq == nil {
		return invalid[T]("FromSeq: nil source")
	}
	return func(yield func(T, error) bool) {
		g := consumerOf(yield)
		defer g.enter(new(call))()
		if g.done() {
			return
		}
		for v := range seq {
			if !yield(v, nil) {
				return
			}
		}
	}
}

// TapError calls fn for every error in seq, for example to log or count it, and
// yields all pairs unchanged.
//
// The call takes place before the consumer sees the error, in the goroutine that
// ranges over the sequence. fn is never called concurrently with itself, unless
// the sequence is used by several loops at the same time.
func TapError[T any](seq iter.Seq2[T, error], fn func(err error)) iter.Seq2[T, error] {
	switch {
	case seq == nil:
		return invalid[T]("TapError: nil source")
	case fn == nil:
		return invalid[T]("TapError: nil function")
	}
	return func(yield func(T, error) bool) {
		g, c := consumerOf(yield), new(call)
		defer g.enter(c)()
		for v, err := range attach(g, c, seq) {
			if err != nil {
				fn(err)
			}
			if !yield(v, err) {
				return
			}
		}
	}
}

// TakeUntilError yields the pairs of seq up to and including the first error.
//
// The error is not swallowed: it is the last pair, so the consumer can tell a
// failure from the end of the source. After it, the source is stopped, together
// with all work that is in progress further up in the pipeline, as if the consumer
// had left the loop. Without an error, the sequence is the same as seq.
func TakeUntilError[T any](seq iter.Seq2[T, error]) iter.Seq2[T, error] {
	if seq == nil {
		return invalid[T]("TakeUntilError: nil source")
	}
	return func(yield func(T, error) bool) {
		g, c := consumerOf(yield), new(call)
		defer g.enter(c)()
		for v, err := range attach(g, c, seq) {
			if !yield(v, err) || err != nil {
				return
			}
		}
	}
}

// Collect returns the items of seq as a slice. It stops at the first error and
// returns it together with the items that came before it. If there are no items,
// the slice is nil.
func Collect[T any](seq iter.Seq2[T, error]) ([]T, error) {
	if seq == nil {
		seq = invalid[T]("Collect: nil source")
	}
	var items []T
	for v, err := range seq {
		if err != nil {
			return items, err
		}
		items = append(items, v)
	}
	return items, nil
}
