package iterpipe

import (
	"context"
	"iter"
	"slices"
	"sync"
	"time"
)

// Batch groups the items of seq into slices of up to size items.
//
// A batch is delivered when it is full, or when timeout has passed since its
// first item arrived, whichever comes first. An item therefore doesn't wait
// longer than timeout for others to join it. With a timeout of 0 there is no such
// limit. When seq ends, the remaining items are delivered as a last, possibly
// smaller batch. Batches are never empty, and each has a slice of its own that
// the consumer may keep.
//
// The slice is new, but the items in it are those of the source. They wait in the
// batch while the source already works on the next ones, so they must stay valid
// after yield has returned. A source that reuses its memory has to yield copies.
// If it reads lines with a [bufio.Scanner], for example, it must not yield the
// result of Bytes, but that of Text or of [bytes.Clone].
//
// While the consumer works on a batch, the stage collects the next one, and stops
// asking the source for more once that is full. If the consumer takes longer
// than timeout, it gets what has been collected as soon as it is back.
//
// Errors don't end the sequence. An error from seq first completes the current
// batch, so that all items that came before the error are delivered before it.
// Then it is yielded with a nil slice, and the next item starts a new batch.
//
// If ctx is done, the items of an incomplete batch are dropped. The package
// documentation describes this case, and what happens when the consumer leaves
// the loop. A size of less than 1 and a negative timeout are invalid.
func Batch[T any](
	ctx context.Context,
	seq iter.Seq2[T, error],
	size int,
	timeout time.Duration,
) iter.Seq2[[]T, error] {
	switch {
	case ctx == nil:
		return invalid[[]T]("Batch: nil context")
	case seq == nil:
		return invalid[[]T]("Batch: nil source")
	case size < 1:
		return invalid[[]T]("Batch: size of %d, need at least 1", size)
	case timeout < 0:
		return invalid[[]T]("Batch: negative timeout of %v", timeout)
	}
	return concurrent(ctx, func(ctx context.Context, g *group) func() (pair[[]T], bool) {
		b := &batcher[T]{
			group:   g,
			size:    size,
			timeout: timeout,
			out:     make(chan pair[[]T]),
			timer:   time.NewTimer(time.Hour), // add sets the real duration
		}
		b.timer.Stop()
		g.goSource(func() { b.fill(seq) }, func() { close(b.out) })
		return func() (pair[[]T], bool) { return b.next(ctx) }
	})
}

// batcher is one iteration over a sequence of Batch.
//
// The goroutine of the source collects the items. It hands over full batches and
// errors through out, and waits until the consumer has taken them. A batch that
// is due before it is full is fetched by the consumer, because the goroutine of
// the source may be blocked in the source at that time.
type batcher[T any] struct {
	group   *group
	size    int
	timeout time.Duration
	out     chan pair[[]T]
	timer   *time.Timer // runs while there is an incomplete batch
	pending []pair[[]T] // what is waiting for the consumer, in this order

	mu    sync.Mutex
	items []T // the current batch
	last  int // the length of the batch before it
}

// fill collects the items of the source until that ends.
func (b *batcher[T]) fill(seq iter.Seq2[T, error]) {
	consume(b.group, seq, b.handOver, func(item T, err error) {
		if err != nil {
			b.complete()
			b.pending = append(b.pending, pair[[]T]{err: err})
		} else if full := b.add(item); full {
			b.complete()
		}
	})
	b.complete()
	b.handOver(false)
}

// complete ends the current batch, unless it is empty.
func (b *batcher[T]) complete() {
	if items := b.take(); len(items) > 0 {
		b.pending = append(b.pending, pair[[]T]{value: items})
	}
}

// handOver waits until the consumer has taken all that is pending. Then there is
// room for the next item.
func (b *batcher[T]) handOver(ahead bool) bool {
	for len(b.pending) > 0 {
		if !send(b.group, b.out, b.pending[0], ahead) {
			return false
		}
		b.pending = slices.Delete(b.pending, 0, 1)
	}
	return true
}

// next waits for the next batch or error.
func (b *batcher[T]) next(ctx context.Context) (pair[[]T], bool) {
	for {
		select {
		case p, ok := <-b.out:
			return p, ok
		case <-b.timer.C:
			// The batch may have become full in the meantime. Then it is empty
			// here and comes through out.
			if items := b.take(); len(items) > 0 {
				return pair[[]T]{value: items}, true
			}
		case <-ctx.Done():
			return pair[[]T]{}, false
		}
	}
}

// add puts item into the current batch and reports whether the batch is full.
func (b *batcher[T]) add(item T) (full bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.items == nil {
		// size may be huge if only the timeout is supposed to matter, so the
		// batch before is the better estimate.
		b.items = make([]T, 0, b.last)
	}
	b.items = append(b.items, item)
	full = len(b.items) == b.size
	if len(b.items) == 1 && !full && b.timeout > 0 {
		b.timer.Reset(b.timeout)
	}
	return full
}

// take removes the items of the current batch and returns them.
func (b *batcher[T]) take() []T {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.timer.Stop()
	items := b.items
	if len(items) > 0 {
		b.items, b.last = nil, len(items)
	}
	return items
}
