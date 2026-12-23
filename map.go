package iterpipe

import (
	"context"
	"iter"
	"runtime"
)

// maxInFlight is far beyond any useful setting of [MapConcurrent]. It is there to
// catch values like math.MaxInt, which would overflow or exhaust the memory.
const maxInFlight = 1 << 24

// MapOption configures [MapConcurrent].
type MapOption func(*mapConfig)

type mapConfig struct {
	workers   int
	ordered   bool
	buffer    int
	bufferSet bool
}

// WithWorkers sets how many calls of the function may run at the same time. The
// default is runtime.GOMAXPROCS(0). For I/O, the right number depends on what
// the service at the other end can take, not on the number of CPUs, so it is
// better to set it. Less than 1 is invalid.
func WithWorkers(n int) MapOption {
	return func(c *mapConfig) { c.workers = n }
}

// WithOrdered sets the order of the results. With true, which is the default,
// they come in the order of the source. A slow item then holds back the results
// after it. With false, each result is delivered as soon as it is available.
func WithOrdered(ordered bool) MapOption {
	return func(c *mapConfig) { c.ordered = ordered }
}

// WithBuffer sets how many pairs the stage may hold in addition to one per
// worker. These are pairs that wait for a free worker, and results that wait for
// the consumer or for their turn. A larger buffer keeps the workers busy when the
// source, the function or the consumer is uneven. With 0, a worker gets a new
// item only after the consumer has taken a result.
//
// The default is the number of workers. Less than 0 is invalid. Every loop
// reserves a few bytes for each pair up front. Workers and buffer together must
// not exceed 1<<24.
func WithBuffer(n int) MapOption {
	return func(c *mapConfig) { c.buffer, c.bufferSet = n, true }
}

// MapConcurrent calls fn for the items of seq, several at a time, and yields
// what it returns. The options are [WithWorkers], [WithOrdered] and
// [WithBuffer]. If an option is given more than once, the last one counts.
//
// Errors don't end the sequence. An error from seq is passed on without a call of
// fn, and an error from fn is yielded like a result. In ordered mode both keep
// their position. To cancel the remaining work at the first error, use
// [TakeUntilError] or [Collect] on the result, or leave the loop.
//
// The stage asks the source for a pair only when it has room for it. It never
// holds more pairs than workers and buffer together, no matter how slow the
// consumer is.
//
// Items wait for a worker, and are used by it, while the source already works on
// the next ones. So they must stay valid after yield has returned. A source that
// reuses its memory has to yield copies. If it reads lines with a [bufio.Scanner],
// for example, it must not yield the result of Bytes, but that of Text or of
// [bytes.Clone].
//
// fn must be safe for concurrent use. Its context is derived from ctx and is
// canceled when the loop ends, for whatever reason. The loop waits for the calls
// in progress without a time limit, so fn has to return when its context is done.
// Results that the consumer has not received by then are dropped. fn should
// therefore return plain data, and nothing that has to be closed or that depends
// on its context, such as a [net/http.Response].
//
// The package documentation describes what happens when ctx is done and when the
// consumer leaves the loop.
func MapConcurrent[In, Out any](
	ctx context.Context,
	seq iter.Seq2[In, error],
	fn func(ctx context.Context, item In) (Out, error),
	opts ...MapOption,
) iter.Seq2[Out, error] {
	cfg := mapConfig{workers: runtime.GOMAXPROCS(0), ordered: true}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if !cfg.bufferSet {
		cfg.buffer = cfg.workers
	}
	switch {
	case ctx == nil:
		return invalid[Out]("MapConcurrent: nil context")
	case seq == nil:
		return invalid[Out]("MapConcurrent: nil source")
	case fn == nil:
		return invalid[Out]("MapConcurrent: nil function")
	case cfg.workers < 1:
		return invalid[Out]("MapConcurrent: %d workers, need at least 1", cfg.workers)
	case cfg.buffer < 0:
		return invalid[Out]("MapConcurrent: buffer of %d, need at least 0", cfg.buffer)
	case cfg.workers > maxInFlight-cfg.buffer:
		return invalid[Out]("MapConcurrent: %d workers and a buffer of %d, limit is %d in total",
			cfg.workers, cfg.buffer, maxInFlight)
	}
	return concurrent(ctx, func(ctx context.Context, g *group) func() (pair[Out], bool) {
		limit := cfg.workers + cfg.buffer
		m := &mapper[In, Out]{
			mapConfig: cfg,
			group:     g,
			fn:        fn,
			room:      make(chan struct{}, limit),
			jobs:      make(chan *task[In, Out], limit),
			queue:     make(chan *task[In, Out], limit),
		}
		g.goWorker(func() { m.work(ctx, 1) })
		g.goSource(func() { consume(g, seq, m.ready, m.take) }, m.finish)
		return func() (pair[Out], bool) { return m.next(ctx) }
	})
}

// mapper is one iteration over a sequence of MapConcurrent.
type mapper[In, Out any] struct {
	mapConfig
	group *group
	fn    func(context.Context, In) (Out, error)

	// room bounds the number of tasks. A task takes a place in it before the
	// source produces the pair, and gives it back when the result goes to the
	// consumer. The other two channels have the same capacity, so sending a task
	// to them never blocks.
	room     chan struct{}
	reserved bool                // there is a place for the next task already
	jobs     chan *task[In, Out] // tasks for the workers
	queue    chan *task[In, Out] // tasks in the order of delivery
}

// task is a pair of the source on its way to the consumer.
type task[In, Out any] struct {
	in   In
	out  pair[Out]
	done chan struct{} // closed when out is final
}

// ready waits for room for the next task.
func (m *mapper[In, Out]) ready(ahead bool) bool {
	if !m.reserved {
		m.reserved = send(m.group, m.room, struct{}{}, ahead)
	}
	return m.reserved
}

// take turns a pair of the source into a task. Where a task enters the queue makes
// the difference between the modes: here in ordered mode, in the order of the
// source, and otherwise in work, when it is done.
func (m *mapper[In, Out]) take(in In, err error) {
	m.reserved = false
	t := &task[In, Out]{in: in, done: make(chan struct{})}
	switch {
	case err != nil:
		t.out.err = err
		close(t.done)
		m.queue <- t
	case m.ordered:
		m.queue <- t
		m.jobs <- t
	default:
		m.jobs <- t
	}
}

// finish follows the last pair, or the panic of the source. It lets the workers
// complete the remaining tasks, and then marks the end of the queue.
func (m *mapper[In, Out]) finish() {
	close(m.jobs)
	m.group.workers.Wait()
	close(m.queue)
}

// work is the n-th worker. It starts the next one when it gets its first task,
// so a short source doesn't cause more goroutines than it can use.
func (m *mapper[In, Out]) work(ctx context.Context, n int) {
	t, ok := receive(ctx, m.jobs)
	if ok && n < m.workers {
		m.group.goWorker(func() { m.work(ctx, n+1) })
	}
	for ok {
		t.out.value, t.out.err = m.fn(ctx, t.in)
		close(t.done)
		if !m.ordered {
			m.queue <- t
		}
		t, ok = receive(ctx, m.jobs)
	}
}

// next waits for the next result.
func (m *mapper[In, Out]) next(ctx context.Context) (pair[Out], bool) {
	t, ok := receive(ctx, m.queue)
	if !ok {
		return pair[Out]{}, false
	}
	select {
	case <-t.done:
		<-m.room
		return t.out, true
	case <-ctx.Done():
		return pair[Out]{}, false
	}
}
