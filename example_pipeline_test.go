package iterpipe_test

import (
	"context"
	"fmt"
	"time"

	"github.com/atoz03/iterpipe"
)

type User struct {
	ID   int
	Name string
}

// listUserIDs stands for an API that returns the IDs of all users in pages.
func listUserIDs(_ context.Context, cursor string) (ids []int, next string, err error) {
	if cursor == "" {
		return []int{1, 2, 3}, "page-2", nil
	}
	return []int{4, 5}, "", nil
}

// getUser stands for a request that loads one user.
func getUser(_ context.Context, id int) (User, error) {
	return User{ID: id, Name: fmt.Sprintf("user-%d", id)}, nil
}

// Read the IDs from a paginated API, load the users with up to 8 requests at a
// time, and store them in batches of 2, or whatever has arrived after a second.
func Example() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ids := iterpipe.Paginate(ctx, "", listUserIDs)
	users := iterpipe.MapConcurrent(ctx, ids, getUser, iterpipe.WithWorkers(8))
	for batch, err := range iterpipe.Batch(ctx, users, 2, time.Second) {
		if err != nil {
			fmt.Println("error:", err)
			return
		}
		fmt.Println("store", batch)
	}
	// Output:
	// store [{1 user-1} {2 user-2}]
	// store [{3 user-3} {4 user-4}]
	// store [{5 user-5}]
}
