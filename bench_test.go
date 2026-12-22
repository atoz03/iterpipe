package iterpipe_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/atoz03/iterpipe"
)

// In all benchmarks, an operation is one item that goes through the pipeline.
// So ns/op is the cost per item, and allocs/op the allocations per item.

func BenchmarkPaginate(b *testing.B) {
	for _, size := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("page=%d", size), func(b *testing.B) {
			page := make([]int, size)
			fetch := func(_ context.Context, left int) ([]int, int, error) {
				n := min(left, size)
				return page[:n], left - n, nil
			}
			b.ReportAllocs()
			for _, err := range iterpipe.Paginate(b.Context(), b.N, fetch) {
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// With a function that does nothing, this measures the overhead of the stage.
func BenchmarkMapConcurrent(b *testing.B) {
	for _, ordered := range []bool{true, false} {
		for _, workers := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("ordered=%t/workers=%d", ordered, workers), func(b *testing.B) {
				b.ReportAllocs()
				seq := iterpipe.MapConcurrent(b.Context(), ints(b.N), identity,
					iterpipe.WithWorkers(workers), iterpipe.WithOrdered(ordered))
				for _, err := range seq {
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// With a function that waits for a millisecond, as a request in a local network
// does, the time per item should go down with the number of workers.
func BenchmarkMapConcurrentIO(b *testing.B) {
	request := func(_ context.Context, n int) (int, error) {
		time.Sleep(time.Millisecond)
		return n, nil
	}
	for _, workers := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.ReportAllocs()
			for _, err := range iterpipe.MapConcurrent(b.Context(), ints(b.N), request, iterpipe.WithWorkers(workers)) {
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkBatch(b *testing.B) {
	for _, timeout := range []time.Duration{0, time.Second} {
		for _, size := range []int{1, 10, 100, 1000} {
			b.Run(fmt.Sprintf("timeout=%v/size=%d", timeout, size), func(b *testing.B) {
				b.ReportAllocs()
				for _, err := range iterpipe.Batch(b.Context(), ints(b.N), size, timeout) {
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// The stages that need no goroutines.
func BenchmarkSynchronous(b *testing.B) {
	b.Run("TapError", func(b *testing.B) {
		b.ReportAllocs()
		for range iterpipe.TapError(ints(b.N), func(error) {}) {
		}
	})
	b.Run("TakeUntilError", func(b *testing.B) {
		b.ReportAllocs()
		for range iterpipe.TakeUntilError(ints(b.N)) {
		}
	})
	b.Run("Collect", func(b *testing.B) {
		b.ReportAllocs()
		if _, err := iterpipe.Collect(ints(b.N)); err != nil {
			b.Fatal(err)
		}
	})
}

func BenchmarkPipeline(b *testing.B) {
	const pageSize = 100
	page := make([]int, pageSize)
	fetch := func(_ context.Context, left int) ([]int, int, error) {
		n := min(left, pageSize)
		return page[:n], left - n, nil
	}
	b.ReportAllocs()
	ctx := b.Context()
	mapped := iterpipe.MapConcurrent(ctx, iterpipe.Paginate(ctx, b.N, fetch), identity, iterpipe.WithWorkers(8))
	if _, err := iterpipe.Collect(iterpipe.Batch(ctx, mapped, 100, time.Second)); err != nil {
		b.Fatal(err)
	}
}

// The cost of starting and stopping a stage, for sequences with a single item.
func BenchmarkSetup(b *testing.B) {
	b.Run("MapConcurrent", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = iterpipe.Collect(iterpipe.MapConcurrent(b.Context(), ints(1), identity, iterpipe.WithWorkers(64)))
		}
	})
	b.Run("Batch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = iterpipe.Collect(iterpipe.Batch(b.Context(), ints(1), 100, time.Second))
		}
	})
}
