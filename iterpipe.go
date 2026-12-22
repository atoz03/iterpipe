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
// therefore concurrently with the body of the loop. No goroutine outlives the
// loop: when it ends, be it with the last pair or through a break, a return, a
// panic or a done context, the stage cancels the function calls in progress,
// stops the source, and waits for both. If the loop ends early, the pairs that
// the stage has read ahead are dropped.
//
// The one exception is a source that is blocked. It can only be stopped when it
// yields, so a stage cannot interrupt it. To keep a break from hanging, the
// stage waits for one second and then leaves the source to end on its own. Let
// sources that can block watch a context, and cancel that context when the
// pipeline is no longer needed. A deferred cancel is enough:
//
//	ctx, cancel := context.WithCancel(ctx)
//	defer cancel()
//
// A panic in the source or in a function passed to a stage is raised again in
// the goroutine that runs the loop. Its value is then an error that contains the
// original stack trace and, if the original value was an error, wraps it. Only a
// source that was left behind has no loop anymore. If it panics, the program
// crashes, as it does after any other panic in a goroutine.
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
		var none T
		yield(none, err)
	}
}

// FromSeq turns a sequence that cannot fail into the source of a pipeline. It
// pairs every value with a nil error.
func FromSeq[T any](seq iter.Seq[T]) iter.Seq2[T, error] {
	if seq == nil {
		return invalid[T]("FromSeq: nil source")
	}
	return func(yield func(T, error) bool) {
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
		for v, err := range seq {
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
// with all work that is in progress further up in the pipeline. Without an error,
// the sequence is the same as seq.
func TakeUntilError[T any](seq iter.Seq2[T, error]) iter.Seq2[T, error] {
	if seq == nil {
		return invalid[T]("TakeUntilError: nil source")
	}
	return func(yield func(T, error) bool) {
		for v, err := range seq {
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
