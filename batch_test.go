package iterpipe_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/atoz03/iterpipe"
)

const ms = time.Millisecond

func TestBatchSize(t *testing.T) {
	for _, tc := range []struct {
		name  string
		items int
		size  int
		want  [][]int
	}{
		{"no items", 0, 3, nil},
		{"incomplete batch", 2, 3, [][]int{{0, 1}}},
		{"last batch is smaller", 7, 3, [][]int{{0, 1, 2}, {3, 4, 5}, {6}}},
		{"last batch is full", 6, 3, [][]int{{0, 1, 2}, {3, 4, 5}}},
		{"single items", 3, 1, [][]int{{0}, {1}, {2}}},
		{"no limit", 5, math.MaxInt, [][]int{{0, 1, 2, 3, 4}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				for _, timeout := range []time.Duration{0, time.Second, math.MaxInt64} {
					got, err := iterpipe.Collect(iterpipe.Batch(t.Context(), ints(tc.items), tc.size, timeout))
					expect(t, "batches", got, tc.want)
					expect(t, "error", err, nil)
				}
			})
		})
	}
}

func TestBatchTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		times   []time.Duration // when the items 0, 1, 2, ... arrive
		size    int
		timeout time.Duration
		want    []event[[]int]
	}{
		{
			name:    "counts from the first item",
			times:   []time.Duration{0, 400 * ms, 800 * ms, 1200 * ms, 2100 * ms, 2300 * ms},
			size:    10,
			timeout: 1000 * ms,
			want: []event[[]int]{
				{at: 1000 * ms, value: []int{0, 1, 2}},
				{at: 2200 * ms, value: []int{3, 4}},
				{at: 2300 * ms, value: []int{5}}, // end of the source
			},
		},
		{
			name:    "no batches while the source is idle",
			times:   []time.Duration{0, time.Hour},
			size:    10,
			timeout: 1000 * ms,
			want: []event[[]int]{
				{at: 1000 * ms, value: []int{0}},
				{at: time.Hour, value: []int{1}},
			},
		},
		{
			// The timer of the first batch would expire at 1000ms.
			name:    "starts again after a full batch",
			times:   []time.Duration{0, 900 * ms, 950 * ms, 5000 * ms},
			size:    2,
			timeout: 1000 * ms,
			want: []event[[]int]{
				{at: 900 * ms, value: []int{0, 1}},
				{at: 1950 * ms, value: []int{2}},
				{at: 5000 * ms, value: []int{3}},
			},
		},
		{
			name:    "zero means none",
			times:   []time.Duration{0, time.Hour, 2 * time.Hour, 3 * time.Hour},
			size:    3,
			timeout: 0,
			want: []event[[]int]{
				{at: 2 * time.Hour, value: []int{0, 1, 2}},
				{at: 3 * time.Hour, value: []int{3}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				seq := iterpipe.Batch(t.Context(), timed(tc.times...), tc.size, tc.timeout)
				expect(t, "batches", record(seq), tc.want)
			})
		})
	}
}

// The timer of a full batch must not affect the batch after it, not even if that
// one starts at the very moment when the timer would have expired.
func TestBatchTimeoutOfFullBatch(t *testing.T) {
	bubble(t, func(t *testing.T) {
		seq := iterpipe.Batch(t.Context(), timed(0, 900*ms, 1000*ms, 5000*ms), 2, 1000*ms)
		want := []event[[]int]{
			{at: 900 * ms, value: []int{0, 1}},
			{at: 2000 * ms, value: []int{2}},
			{at: 5000 * ms, value: []int{3}},
		}
		for range 500 {
			if expect(t, "batches", record(seq), want); t.Failed() {
				return
			}
		}
	})
}

// While the consumer is busy, the next batch grows. It is delivered at once if
// it is due when the consumer comes back.
func TestBatchSlowConsumer(t *testing.T) {
	bubble(t, func(t *testing.T) {
		var times []time.Duration
		for i := range 10 {
			times = append(times, time.Duration(i)*500*ms)
		}
		start := time.Now()
		var got []event[[]int]
		for batch, err := range iterpipe.Batch(t.Context(), timed(times...), 5, 700*ms) {
			got = append(got, event[[]int]{time.Since(start), batch, err})
			if len(got) == 1 {
				time.Sleep(2000 * ms)
			}
		}
		expect(t, "batches", got, []event[[]int]{
			{at: 700 * ms, value: []int{0, 1}},
			{at: 2700 * ms, value: []int{2, 3, 4, 5}}, // due since 1700ms
			{at: 3700 * ms, value: []int{6, 7}},
			{at: 4500 * ms, value: []int{8, 9}},
		})
	})
}

func TestBatchReadsAhead(t *testing.T) {
	bubble(t, func(t *testing.T) {
		for _, timeout := range []time.Duration{0, time.Second} {
			produced := 0
			src := func(yield func(int, error) bool) {
				for produced++; yield(produced, nil); produced++ {
				}
			}
			consumed := 0
			for batch := range iterpipe.Batch(t.Context(), src, 3, timeout) {
				consumed += len(batch)
				time.Sleep(time.Minute)
				synctest.Wait()
				expect(t, "items ahead of the consumer", produced-consumed, 3)
				if consumed == 12 {
					break
				}
			}
		}
	})
}

func TestBatchErrors(t *testing.T) {
	bubble(t, func(t *testing.T) {
		err1, err2 := errors.New("1"), errors.New("2")
		src := pairs(0, 1, err1, 2, 3, 4, err1, err2, 5)
		for _, timeout := range []time.Duration{0, time.Second} {
			got := record(iterpipe.Batch(t.Context(), src, 3, timeout))
			expect(t, "pairs", got, []event[[]int]{
				{value: []int{0, 1}},
				{err: err1},
				{value: []int{2, 3, 4}},
				{err: err1},
				{err: err2},
				{value: []int{5}},
			})
		}
	})
}

func TestBatchCanceledWithIncompleteBatch(t *testing.T) {
	bubble(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*ms)
		defer cancel()
		src := timed(0, 1000*ms, 1400*ms, 1600*ms)
		start := time.Now()
		got := record(iterpipe.Batch(ctx, src, 2, time.Minute))
		expect(t, "pairs", got, []event[[]int]{
			{at: 1000 * ms, value: []int{0, 1}},
			{at: 1500 * ms, err: context.DeadlineExceeded},
		})
		expect(t, "end of the loop", time.Since(start), 1600*ms)
	})
}

// The consumer may keep a batch and append to it.
func TestBatchOwnsItsSlice(t *testing.T) {
	bubble(t, func(t *testing.T) {
		var batches [][]int
		for batch := range iterpipe.Batch(t.Context(), ints(9), 3, 0) {
			batches = append(batches, batch)
			_ = append(batch, -1, -1, -1)
			synctest.Wait()
		}
		expect(t, "batches", batches, [][]int{{0, 1, 2}, {3, 4, 5}, {6, 7, 8}})
	})
}
