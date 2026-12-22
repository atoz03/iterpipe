package iterpipe

import (
	"context"
	"errors"
	"fmt"
	"iter"
)

// Paginate yields the items of a paginated API, page by page.
//
// It calls fetch with the cursor start, yields the items of that page, and goes
// on with the cursor next that fetch has returned. The zero value of C as next
// marks the last page. This fits page tokens, where "" or a nil pointer means
// that there are no more pages, as well as page numbers, where that is 0. start
// may be any cursor, for instance one that was saved to resume from.
//
// A page is fetched only after the consumer has taken all items of the page
// before it. A page without items is skipped. Paginate doesn't check for
// repeated cursors: a fetch that keeps returning the same one is called until
// the consumer stops or ctx is done.
//
// If fetch fails, the sequence yields the error and ends, and items that were
// returned with the error are ignored. If ctx is done, the sequence ends as
// described in the package documentation. fetch receives ctx and should return
// when it is done.
func Paginate[T any, C comparable](
	ctx context.Context,
	start C,
	fetch func(ctx context.Context, cursor C) (items []T, next C, err error),
) iter.Seq2[T, error] {
	switch {
	case ctx == nil:
		return invalid[T]("Paginate: nil context")
	case fetch == nil:
		return invalid[T]("Paginate: nil function")
	}
	return func(yield func(T, error) bool) {
		var (
			none T
			end  C
		)
		cursor := start
		for {
			if err := contextError(ctx); err != nil {
				yield(none, err)
				return
			}
			items, next, err := fetch(ctx, cursor)
			if err != nil {
				// A fetch that ctx has interrupted may return any error. Make
				// sure that it can be recognized.
				if ctxErr := contextError(ctx); ctxErr != nil && !errors.Is(err, ctxErr) {
					err = fmt.Errorf("%w: %w", ctxErr, err)
				}
				yield(none, err)
				return
			}
			for _, item := range items {
				if err := contextError(ctx); err != nil {
					yield(none, err)
					return
				}
				if !yield(item, nil) {
					return
				}
			}
			if next == end {
				return
			}
			cursor = next
		}
	}
}
