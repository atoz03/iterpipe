package iterpipe

import (
	"runtime"
	"sync"
)

// If there is a function from outside this package between two stages, the yield
// that the first one gets is not from relay, but from that function. Then the two
// have only one thing in common: as a rule, the function ranges over the first
// stage in the goroutine in which the second one has called it. That is the
// goroutine of its source.
//
// Go has no variables that belong to a goroutine. But every function can find out
// which functions have called it, by looking at the stack. So the goroutine of a
// source has a number, and it begins with calls of bit0 and bit1 that spell this
// number in binary.
//
// The number that Go itself gives to each goroutine only shows up in the text of a
// stack trace. Printing that takes longer than starting a stage, and there is a
// lock on it for the whole program.

// sources has the groups whose source is running.
var sources registry

type registry struct {
	mu     sync.Mutex
	groups []*group // by the number of the goroutine; nil if it is free
	free   []int    // The numbers are used again, which keeps them small.
}

// run calls f. During the call, current returns g in the same goroutine.
func (r *registry) run(g *group, f func()) {
	n := r.add(g)
	defer r.remove(n)
	spell(n, f)
}

func (r *registry) add(g *group) (n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if last := len(r.free) - 1; last >= 0 {
		n, r.free = r.free[last], r.free[:last]
		r.groups[n] = g
		return n
	}
	r.groups = append(r.groups, g)
	return len(r.groups) - 1
}

func (r *registry) remove(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups[n] = nil
	r.free = append(r.free, n)
}

func (r *registry) get(n int) *group {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n < 0 || n >= len(r.groups) {
		return nil
	}
	return r.groups[n]
}

// idle reports whether no source is running.
func (r *registry) idle() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.free) == len(r.groups)
}

// current returns the group whose source is running in the current goroutine, or
// nil if this is any other goroutine.
func (r *registry) current() *group {
	if r.idle() {
		return nil
	}
	stack := make([]uintptr, 64)
	n := runtime.Callers(1, stack)
	for n == len(stack) {
		stack = make([]uintptr, 2*len(stack))
		n = runtime.Callers(1, stack)
	}
	frames := runtime.CallersFrames(stack[:n])
	number := 0
	for { // from the last call to the first
		frame, more := frames.Next()
		switch frame.Entry {
		case entryOfBit0:
			number = 2 * number
		case entryOfBit1:
			number = 2*number + 1
		case entryOfSpell:
			return r.get(number)
		}
		if !more {
			break
		}
	}
	return nil
}

var (
	entryOfSpell = codePointer(spell)
	entryOfBit0  = codePointer(bit0)
	entryOfBit1  = codePointer(bit1)
)

// spell calls f through a function for each bit of n, beginning with the lowest.
//
//go:noinline
func spell(n int, f func()) {
	var bits []bit
	for ; n > 0; n /= 2 {
		if n%2 == 0 {
			bits = append(bits, bit0)
		} else {
			bits = append(bits, bit1)
		}
	}
	bits = append(bits, func([]bit) { f() })
	bits[0](bits[1:])
}

// bit is a function that calls the first of the others, and passes it the rest.
type bit func(others []bit)

//go:noinline
func bit0(others []bit) { others[0](others[1:]) }

//go:noinline
func bit1(others []bit) { others[0](others[1:]) }
