package iterpipe

import (
	"sync"
	"testing"
)

// All other tests are in package iterpipe_test. This one has to look inside: from
// the outside, one would hardly notice that numbers get lost, or that one of them
// is read wrongly once in a while.
func TestRegistry(t *testing.T) {
	const sources = 300 // for numbers of different lengths
	var r registry
	for range 3 {
		var all, running sync.WaitGroup
		running.Add(sources)
		for range sources {
			all.Go(func() {
				g := new(group)
				r.run(g, func() {
					running.Done()
					running.Wait() // Now all numbers are in use.
					if r.current() != g {
						t.Error("a source got the wrong group")
					}
					var other sync.WaitGroup
					other.Go(func() {
						if r.current() != nil {
							t.Error("a goroutine that is not a source got a group")
						}
					})
					other.Wait()
				})
				if r.current() != nil {
					t.Error("there is still a group after the end of the source")
				}
			})
		}
		all.Wait()
		if !r.idle() || len(r.groups) != sources {
			t.Errorf("%d numbers, of which %d are free, want %d for both", len(r.groups), len(r.free), sources)
		}
		for _, g := range r.groups {
			if g != nil {
				t.Fatal("a group is still there after the end of its source")
			}
		}
	}
}
