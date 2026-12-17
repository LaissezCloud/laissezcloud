package matchingo

import (
	"runtime"
	"sync/atomic"
	"time"
)

// Parallel passes over an array tree (SetArrayWorkers): the range of books of one pass is
// divided among several goroutines. Requests are still processed one after the other, and
// a pass ends when all its parts are done, so the result is the same as without this.

// Fewest books per goroutine.
var minBooksPerWorker int32 = 4096

// A worker waits actively this long for the next pass before it sleeps.
const passActiveWait = time.Millisecond

type passWorker struct {
	passes   atomic.Uint32 // incremented for each pass this worker takes part in
	sleeping atomic.Bool
	wake     chan struct{}
	_        [64]byte // own cache line
}

var (
	passWorkers []*passWorker
	curPass     struct {
		lo, hi int32
		parts  int32
		f      func(lo, hi int32)
	}
	passing   atomic.Int32        // workers that have not finished the pass
	passPanic atomic.Pointer[any] // a panic in a part, raised again by the caller
)

func partOf(i int32) {
	defer func() {
		if r := recover(); r != nil {
			passPanic.Store(&r)
		}
	}()
	passPart(i)
}

// SetArrayWorkers sets the number of goroutines of a pass over an array tree (1: none).
// At most half of the cores are used. Call it before the first order.
func SetArrayWorkers(n int) int {
	n = max(1, min(n, runtime.GOMAXPROCS(0)/2))
	for i := len(passWorkers) + 1; i < n; i++ {
		w := &passWorker{wake: make(chan struct{}, 1)}
		passWorkers = append(passWorkers, w)
		go w.run(int32(i))
	}
	return len(passWorkers) + 1
}

func (w *passWorker) run(i int32) {
	for seen := uint32(0); ; seen++ {
		w.wait(seen)
		partOf(i)
		passing.Add(-1)
	}
}

// wait returns when there is a pass after the first `seen` ones
func (w *passWorker) wait(seen uint32) {
	start := time.Now()
	for n := 1; w.passes.Load() == seen; n++ {
		if n%256 != 0 || time.Since(start) < passActiveWait {
			continue
		}
		w.sleeping.Store(true)
		if w.passes.Load() == seen || !w.sleeping.CompareAndSwap(true, false) {
			<-w.wake
		}
		start = time.Now()
	}
}

func passPart(i int32) {
	p := &curPass
	n := p.hi - p.lo + 1
	p.f(p.lo+int32(int64(i)*int64(n)/int64(p.parts)), p.lo+int32(int64(i+1)*int64(n)/int64(p.parts))-1)
}

// eachRange calls f for parts of the range lo..hi that cover it, in parallel if it is long
func eachRange(lo, hi int32, f func(lo, hi int32)) {
	parts := min(int32(len(passWorkers)+1), (hi-lo+1)/minBooksPerWorker)
	if parts <= 1 {
		f(lo, hi)
		return
	}
	curPass.lo, curPass.hi, curPass.parts, curPass.f = lo, hi, parts, f
	passing.Store(parts - 1)
	for _, w := range passWorkers[:parts-1] {
		w.passes.Add(1)
		if w.sleeping.CompareAndSwap(true, false) {
			w.wake <- struct{}{}
		}
	}
	partOf(0)
	for n := 1; passing.Load() > 0; n++ {
		if n%1024 == 0 {
			runtime.Gosched()
		}
	}
	if r := passPanic.Swap(nil); r != nil {
		panic(*r)
	}
}
