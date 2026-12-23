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
// described in the package documentation. A page that fetch returns after that is
// dropped, because fetch may have been interrupted without saying so.
//
// The context of fetch is ctx, or derived from it if the items go directly to
// another stage. In that case it is also canceled when the loop over that stage
// ends, and at the end of the sequence. fetch has to return when its context is
// done. The items should be plain data: they must not depend on that context, or
// on memory that fetch uses again for the next page.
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
		fetchCtx := ctx
		if g := consumerOf(yield); g != nil {
			var cancel context.CancelFunc
			fetchCtx, cancel = context.WithCancel(ctx)
			defer cancel()
			defer g.enter(&call{end: cancel})()
		}
		// over reports whether the iteration has to end. If ctx is not the reason,
		// it is the consumer, and there is nothing to report.
		//
		// Always look at both contexts, and at fetchCtx first. The end of ctx may
		// take a moment to get to fetchCtx. The other way round, ctx could end
		// between the two, and that would pass for the end of the loop.
		over := func() (bool, error) {
			ended := fetchCtx.Err() != nil
			err := contextError(ctx)
			return ended || err != nil, err
		}
		cursor := start
		for {
			if ended, err := over(); ended {
				if err != nil {
					yield(none, err)
				}
				return
			}
			items, next, err := fetch(fetchCtx, cursor)
			if ended, ctxErr := over(); ended {
				// A fetch that ctx has interrupted may return any error. It may
				// also return an empty page without an error, which must not pass
				// for the last one. Make sure that the reason can be recognized.
				switch {
				case ctxErr == nil:
					return
				case err == nil:
					err = ctxErr
				case !errors.Is(err, ctxErr):
					err = fmt.Errorf("%w: %w", ctxErr, err)
				}
			}
			if err != nil {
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
