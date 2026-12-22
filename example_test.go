package iterpipe_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/atoz03/iterpipe"
)

func ExampleFromSeq() {
	names := slices.Values([]string{"a", "b"})
	for name, err := range iterpipe.FromSeq(names) {
		fmt.Println(name, err)
	}
	// Output:
	// a <nil>
	// b <nil>
}

func ExamplePaginate() {
	// The API returns the token of the next page, and "" with the last page.
	list := func(ctx context.Context, token string) (items []string, next string, err error) {
		if token == "" {
			return []string{"a", "b"}, "token-2", nil
		}
		return []string{"c"}, "", nil
	}
	for item, err := range iterpipe.Paginate(context.Background(), "", list) {
		if err != nil {
			fmt.Println("error:", err)
			return
		}
		fmt.Println(item)
	}
	// Output:
	// a
	// b
	// c
}

func ExamplePaginate_pageNumbers() {
	const pages = 3
	list := func(ctx context.Context, page int) (items []string, next int, err error) {
		if page < pages {
			next = page + 1 // otherwise 0, which ends the sequence
		}
		return []string{fmt.Sprintf("item on page %d", page)}, next, nil
	}
	items, err := iterpipe.Collect(iterpipe.Paginate(context.Background(), 1, list))
	fmt.Println(items, err)
	// Output: [item on page 1 item on page 2 item on page 3] <nil>
}

func ExampleMapConcurrent() {
	square := func(ctx context.Context, n int) (int, error) { return n * n, nil }

	numbers := iterpipe.FromSeq(slices.Values([]int{1, 2, 3, 4}))
	squares, err := iterpipe.Collect(
		iterpipe.MapConcurrent(context.Background(), numbers, square, iterpipe.WithWorkers(4)))
	fmt.Println(squares, err)
	// Output: [1 4 9 16] <nil>
}

// Without the order of the source, a slow item doesn't hold back the others.
func ExampleWithOrdered() {
	square := func(ctx context.Context, n int) (int, error) { return n * n, nil }

	numbers := iterpipe.FromSeq(slices.Values([]int{1, 2, 3, 4}))
	squares := iterpipe.MapConcurrent(context.Background(), numbers, square,
		iterpipe.WithWorkers(4),
		iterpipe.WithOrdered(false),
	)
	for n, err := range squares {
		if err != nil {
			fmt.Println("error:", err)
			return
		}
		fmt.Println(n)
	}
	// Unordered output:
	// 1
	// 4
	// 9
	// 16
}

func ExampleBatch() {
	numbers := iterpipe.FromSeq(slices.Values([]int{1, 2, 3, 4, 5}))
	for batch, err := range iterpipe.Batch(context.Background(), numbers, 2, time.Second) {
		fmt.Println(batch, err)
	}
	// Output:
	// [1 2] <nil>
	// [3 4] <nil>
	// [5] <nil>
}

// Log all errors, and go on after those that concern a single item only. Any
// other error, such as a page that cannot be read or a context that is done,
// means that items are missing at the end.
func ExampleTapError() {
	errNotFound := errors.New("not found")
	load := func(ctx context.Context, id int) (string, error) {
		if id == 2 {
			return "", fmt.Errorf("load user %d: %w", id, errNotFound)
		}
		return fmt.Sprintf("user-%d", id), nil
	}

	ids := iterpipe.FromSeq(slices.Values([]int{1, 2, 3}))
	users := iterpipe.MapConcurrent(context.Background(), ids, load)
	users = iterpipe.TapError(users, func(err error) { fmt.Println("log:", err) })
	for user, err := range users {
		if errors.Is(err, errNotFound) {
			continue
		}
		if err != nil {
			fmt.Println("error:", err)
			return
		}
		fmt.Println(user)
	}
	// Output:
	// user-1
	// log: load user 2: not found
	// user-3
}

// The error is the last pair, and the item after it is never seen.
func ExampleTakeUntilError() {
	source := func(yield func(int, error) bool) {
		_ = yield(1, nil) && yield(0, errors.New("connection lost")) && yield(2, nil)
	}
	for n, err := range iterpipe.TakeUntilError(source) {
		fmt.Println(n, err)
	}
	// Output:
	// 1 <nil>
	// 0 connection lost
}

func ExampleCollect() {
	source := func(yield func(int, error) bool) {
		_ = yield(1, nil) && yield(2, nil) && yield(0, errors.New("connection lost"))
	}
	items, err := iterpipe.Collect(source)
	fmt.Println(items, err)
	// Output: [1 2] connection lost
}
