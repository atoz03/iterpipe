# iterpipe

[![Go Reference](https://pkg.go.dev/badge/github.com/atoz03/iterpipe.svg)](https://pkg.go.dev/github.com/atoz03/iterpipe)
[![CI](https://github.com/atoz03/iterpipe/actions/workflows/ci.yml/badge.svg)](https://github.com/atoz03/iterpipe/actions/workflows/ci.yml)

Pipeline stages for server-side I/O in Go, built on `iter.Seq2[T, error]`: read paginated APIs, map items concurrently, and batch them by size and time.

```go
ids := iterpipe.Paginate(ctx, "", listUserIDs)
users := iterpipe.MapConcurrent(ctx, ids, getUser, iterpipe.WithWorkers(8))
for batch, err := range iterpipe.Batch(ctx, users, 100, time.Second) {
	// ...
}
```

It has no dependencies outside the standard library. The API may still change before v1.

## Motivation

`iter.Seq2[T, error]` is a good type for a stream of items that can fail along the way. It works with a plain `for ... range`, and the consumer can stop at any time. But the standard library has no stages for the jobs that come up whenever a service moves data:

- **Pagination** mixes the handling of cursors with the handling of items.
- **Concurrent mapping** needs a worker pool, a bounded buffer, and a way to put the results back in order.
- **Batching by size and time** needs a timer that goes off while the code is waiting for the next item, which a simple loop cannot do.

These are easy to write for the good case. The trouble starts when the consumer leaves the loop early, when the context is canceled, or when a function panics. Then goroutines leak, or a stream that was cut short looks like a complete one. iterpipe takes care of these cases, and its tests cover them.

It is made for work that waits: requests, queries, files. `MapConcurrent` costs a few microseconds per item, so it doesn't pay off for small computations.

## Installation

```sh
go get github.com/atoz03/iterpipe
```

iterpipe requires Go 1.25 or later.

## Quick start

This program reads user IDs from a paginated API, loads the users with up to 8 requests at a time, and stores them in batches of 2. A batch that is not full after a second is stored as it is.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/atoz03/iterpipe"
)

type User struct {
	ID   int
	Name string
}

// These three functions stand for calls to an API and a database.

func listUserIDs(ctx context.Context, cursor string) (ids []int, next string, err error) {
	if cursor == "" {
		return []int{1, 2, 3}, "page-2", nil
	}
	return []int{4, 5}, "", nil // no next cursor: this is the last page
}

func getUser(ctx context.Context, id int) (User, error) {
	return User{ID: id, Name: fmt.Sprintf("user-%d", id)}, nil
}

func storeUsers(ctx context.Context, users []User) error {
	fmt.Println("store", users)
	return nil
}

func syncUsers(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ids := iterpipe.Paginate(ctx, "", listUserIDs)
	users := iterpipe.MapConcurrent(ctx, ids, getUser, iterpipe.WithWorkers(8))
	for batch, err := range iterpipe.Batch(ctx, users, 2, time.Second) {
		if err != nil {
			return err
		}
		if err := storeUsers(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if err := syncUsers(context.Background()); err != nil {
		log.Fatal(err)
	}
}
```

It prints:

```
store [{1 user-1} {2 user-2}]
store [{3 user-3} {4 user-4}]
store [{5 user-5}]
```

## API overview

The [reference](https://pkg.go.dev/github.com/atoz03/iterpipe) has the details and an example for each function.

| Function | What it does |
|---|---|
| `FromSeq(seq)` | Turns an `iter.Seq[T]`, such as `slices.Values(s)`, into an `iter.Seq2[T, error]`. |
| `Paginate(ctx, start, fetch)` | Yields the items of a paginated API. `fetch` gets a cursor and returns the items and the next cursor. A zero next cursor (`""`, `0`, `nil`) marks the last page. |
| `MapConcurrent(ctx, seq, fn, opts...)` | Calls `fn` for several items at a time. |
| `Batch(ctx, seq, size, timeout)` | Groups items into slices. A batch is delivered when it has `size` items, or `timeout` after its first item. A timeout of `0` means no time limit. |
| `TapError(seq, fn)` | Calls `fn` for every error, for example to log it, and changes nothing. |
| `TakeUntilError(seq)` | Ends the sequence after the first error, which is the last pair. |
| `Collect(seq)` | Returns the items as a slice. Stops at the first error and returns it with the items before it. |

`MapConcurrent` has three options:

| Option | Default | Meaning |
|---|---|---|
| `WithWorkers(n)` | `runtime.GOMAXPROCS(0)` | How many calls of `fn` may run at a time. For I/O, choose what the other end can take. |
| `WithOrdered(bool)` | `true` | Whether results come in the order of the source, or each as soon as it is available. |
| `WithBuffer(n)` | number of workers | How many pairs the stage may hold in addition to one per worker. |

Invalid arguments don't cause a panic. The sequence then yields a single error that matches `ErrInvalidArgument`.

### Errors

Errors are elements of the sequence. `MapConcurrent` and `Batch` pass them on and continue, so one bad item doesn't cost the others. What happens next is up to the consumer.

Stop at the first error, and cancel the requests that are still running:

```go
users, err := iterpipe.Collect(iterpipe.MapConcurrent(ctx, ids, getUser))
```

Log every error, but go on if only one user is missing:

```go
users := iterpipe.MapConcurrent(ctx, ids, getUser)
users = iterpipe.TapError(users, func(err error) { slog.Warn("load user", "err", err) })
for user, err := range users {
	if errors.Is(err, ErrNotFound) {
		continue
	}
	if err != nil {
		return err
	}
	// ...
}
```

Skip only errors that you know to concern a single item, as in this example. Any other error may be the end of a sequence that was cut short: `Paginate` ends after an error, and so does every stage when its context is done.

## Concurrency guarantees

**A sequence without an error is complete.** When the context is done, `Paginate`, `MapConcurrent` and `Batch` yield no more items. If anything is missing, the last pair is an error that matches both `ctx.Err()` and `context.Cause(ctx)`.

**No goroutine outlives the loop.** This holds for every way out: the last pair, `break`, `return`, a panic, or a canceled context. The stages cancel the contexts of the `fn` and `fetch` calls in progress, stop their sources, and wait until all of them have returned, however long their cleanup takes. So the code after the loop can release what the pipeline has used. If the context is canceled, you get the error at once, and the loop does its waiting when it ends.

There is one exception: a source of your own that is busy or blocked when you leave the loop without canceling the context. See [Sources of your own](#sources-of-your-own).

**Memory is bounded.** `MapConcurrent` never holds more pairs than workers and buffer together. `Batch` never reads more than one batch ahead. A slow consumer slows down the source.

**Panics reach the consumer.** A panic in the source or in `fn` is raised again in the goroutine that runs the loop. A `recover` there works, as in an HTTP handler, and one bad item doesn't bring down the server. The value is an error with the original stack trace.

A panic doesn't wait until the stages after it have room for another pair, even if there are functions of your own in between, such as a filter. But two kinds of functions can put it off: one that yields several pairs for each one it takes, because it first needs room for the rest of them, and one that runs the failed stage in another goroutine, as `iter.Pull2` does. If the stage after that is full, and its calls don't return before their context is done, the panic has to wait for that. So use a context with a deadline there.

In return, the stages expect this from your code:

- `fn` is safe for concurrent use.
- `fn` and `fetch` return when their context is done. The loop waits for them without a time limit, because it cannot tell whether a call ignores its context or is cleaning up.
- `fn` and `fetch` return plain data. Results that are still in the buffer when the loop ends early are dropped, so nothing would close them. And their context is canceled when the loop ends, if not before.
- The source of `MapConcurrent` and `Batch` runs in its own goroutine. Don't share variables between it and the body of the loop without synchronization.

### Sources of your own

Any `iter.Seq2[T, error]` can be the source of a stage if it sticks to three rules:

1. **It returns when `yield` reports `false`.** If `yield` is called by another function of yours, such as a closure around it, that has to let the source know.
2. **It returns when the context is done, even if it is blocked.** That is the context that the stages after it use. The loop waits for the source without a time limit, so a source that ignores the context holds up the end of the loop.
3. **Its items stay valid after `yield` has returned.** The stages read ahead: they queue and collect items while the source already works on the next ones. A source that reuses its memory has to yield copies.

This source reads lines from a connection. Reading doesn't take a context, and the slice that `Bytes` returns is only valid until the next call of `Scan`:

```go
func lines(ctx context.Context, conn net.Conn) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		// Let the end of the context interrupt a read that is blocked.
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		defer stop()

		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			if !yield(bytes.Clone(scanner.Bytes()), nil) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			yield(nil, err)
		}
	}
}
```

If nothing can interrupt a call, make it in a goroutine of your own, and wait for its result or for `ctx.Done()`. That goroutine is then yours to look after.

**Cancel the context before you leave the loop.** A `break` or `return` doesn't end the context. The stages of iterpipe tell each other when the loop ends, but a source of your own only finds out when it yields the next time. Until then it has one second in total, be it busy or blocked, unless the context is done. After that, the stage leaves it behind. Waiting longer could be a deadlock, because the source may need the very `cancel` that is deferred until after the loop.

This also applies to

- a step of your own between two stages, such as a filter. The stages before it only find out through it, and are left behind together with it.
- a source that passes its `yield` on to a stage, as in `iterpipe.Paginate(ctx, start, fetch)(yield)`. That stage is told, and the loop waits for it without a time limit. But it returns as it does after its last pair, so the source doesn't find out by that. What it does next counts toward its second.

What is left behind goes on until it returns, including any cleanup it runs after its next yield or after its context is done. Until then it may overlap with the code after the loop, and if it panics, the program crashes. A `cancel` in the loop rules this out:

```go
ctx, cancel := context.WithCancel(ctx)
defer cancel()

for batch, err := range iterpipe.Batch(ctx, lines(ctx, conn), 100, time.Second) {
	if err != nil {
		cancel() // now the loop waits for lines, however long that takes
		return err
	}
	// ...
}
```

`Collect` leaves the loop at the first error, too. `iterpipe.Collect(iterpipe.TapError(seq, func(error) { cancel() }))` cancels the context before that.

## Development

```sh
go vet ./...
go test -race ./...
go test -run='^$' -bench=. -benchmem ./...
```

The tests use [`testing/synctest`](https://pkg.go.dev/testing/synctest). Timeouts and the order of events are checked exactly, on a fake clock, and a goroutine that is left behind fails the test.

## License

[MIT](LICENSE)
