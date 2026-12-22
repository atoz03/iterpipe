package iterpipe_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"iter"
	"net"

	"github.com/atoz03/iterpipe"
)

// lines yields the lines that arrive at conn, until ctx is done.
func lines(ctx context.Context, conn net.Conn) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		// Reading doesn't take a context. Let the end of ctx interrupt it.
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		defer stop()

		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			// The scanner reuses the memory, but the next stage reads ahead.
			if !yield(bytes.Clone(scanner.Bytes()), nil) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			yield(nil, err)
		}
	}
}

// A source of your own has to return when its context is done, even while it is
// blocked, and it must not reuse the memory of its items.
func Example_source() {
	conn, server := net.Pipe()
	go fmt.Fprint(server, "one\ntwo\nthree\n") // and nothing after that

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for batch, err := range iterpipe.Batch(ctx, lines(ctx, conn), 3, 0) {
		if err != nil {
			cancel()
			fmt.Println("error:", err)
			return
		}
		fmt.Printf("%s\n", batch)
		cancel() // before the break, so that the loop waits for lines
		break
	}
	// Output: [one two three]
}
