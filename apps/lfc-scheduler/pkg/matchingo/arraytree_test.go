package matchingo

import (
	"crypto/sha256"
	"fmt"
	"math/rand"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nikolaydubina/fpdecimal"
)

func init() {
	dumpArrayBook = func(b *OrderBook) (string, bool) {
		r := b.at.Load()
		if r == nil {
			return "", false
		}
		t, i := r.t, r.i
		var sb strings.Builder
		fmt.Fprintf(&sb, "%s%s", b.Name, b)
		for _, s := range []Side{Sell, Buy} {
			bs := t.side(i, s)
			fmt.Fprintf(&sb, "len %d depth %d:", bs.len, len(bs.lv))
			for _, l := range bs.lv {
				fmt.Fprintf(&sb, " [%s %s", l.price, l.volume)
				q := t.queue(i, s, l.price)
				if len(q) != int(l.count) {
					fmt.Fprintf(&sb, " COUNT %d", l.count)
				}
				for _, o := range q {
					fmt.Fprintf(&sb, " %s:%s:%s", o.ID(), o.Quantity(), o.Role())
				}
				sb.WriteString("]")
			}
			sb.WriteString("\n")
		}
		var ids []string
		for _, first := range t.orders {
			for o := first; o != nil; o = o.sameID {
				if t.mapped(o, i) {
					ids = append(ids, fmt.Sprintf("%s:%s:%s", o.id, o.Quantity(), o.orderType))
				}
			}
		}
		if ids == nil {
			ids = []string{}
		}
		sort.Strings(ids)
		fmt.Fprintf(&sb, "orders %v\n", ids)
		return sb.String(), true
	}
}

// queue returns the queue of book i at price p, in time order
func (t *tree) queue(i int32, s Side, p fpdecimal.Decimal) []*Order {
	var q []*Order
	if s == Sell {
		bs := &t.asks[i]
		for n := bs.lv[bs.find(p, false)].head; n >= 0; n = t.nodes[n].next {
			q = append(q, t.nodes[n].o)
		}
		return q
	}
	for a := i; a >= 0; a = t.parent[a] {
		for _, oq := range t.own[a] {
			if oq.price == p {
				for n := oq.head; n >= 0; n = t.nodes[n].next {
					if o := t.nodes[n].o; t.mapped(o, i) {
						q = append(q, o)
					}
				}
			}
		}
	}
	sort.Slice(q, func(a, b int) bool { return q[a].seq < q[b].seq })
	return q
}

var seqShapes = []string{"single", "scale", "groups", "chain", "random"}

func firstDiff(a, b string) string {
	la, lb := strings.Split(a, "\n"), strings.Split(b, "\n")
	for k := 0; k < len(la) && k < len(lb); k++ {
		if la[k] != lb[k] {
			lo := max(0, k-3)
			return fmt.Sprintf("line %d:\n--- books\n%s\n--- array\n%s", k,
				strings.Join(la[lo:min(len(la), k+3)], "\n"), strings.Join(lb[lo:min(len(lb), k+3)], "\n"))
		}
	}
	return fmt.Sprintf("lengths %d %d", len(la), len(lb))
}

// compare runs the sequence with separate books and with an array tree
func compare(t *testing.T, shape string, seed int64, o seqOpts) (string, bool) {
	t.Helper()
	SetArrayTree(false)
	want := runSeq(shape, seed, o)
	SetArrayTree(true)
	got := runSeq(shape, seed, o)
	SetArrayTree(false)
	if got != want {
		t.Errorf("%s seed %d exotic %v: %s", shape, seed, o.exotic, firstDiff(want, got))
		return want, false
	}
	return want, true
}

// The same results and final state as separate books (run with -race too).
func TestArrayTreeSameResults(t *testing.T) {
	seeds := 20
	if testing.Short() {
		seeds = 3
	}
	for _, shape := range seqShapes {
		for seed := int64(1); seed <= int64(seeds); seed++ {
			compare(t, shape, seed, seqOpts{n: 3000})
		}
	}
}

// Market, IOC and FOK orders, then also stop orders and OCO. Separate books can panic on
// some of these (e.g. an OCO order that cancels a stop order); then both must panic at the
// same request.
func TestArrayTreeSameResultsExotic(t *testing.T) {
	seeds := 40
	if testing.Short() {
		seeds = 5
	}
	for _, o := range []seqOpts{
		{n: 3000, exotic: true},
		{n: 3000, exotic: true, stops: true},
		{n: 3000, exotic: true, oco: true},
		{n: 3000, exotic: true, stops: true, oco: true},
	} {
		seqs, panics, steps := 0, 0, 0
		for _, shape := range seqShapes {
			for seed := int64(1); seed <= int64(seeds); seed++ {
				out, _ := compare(t, shape, seed, o)
				seqs++
				if strings.HasSuffix(out, "PANIC\n") {
					panics++
				}
				steps += strings.Count(out, "\n")
			}
		}
		t.Logf("%+v: %d sequences, %d ended in a panic, %d lines of output", o, seqs, panics, steps)
	}
}

// The same with the passes over the books divided among goroutines.
func TestArrayTreeSameResultsParallel(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	defer func(m int32) { minBooksPerWorker = m }(minBooksPerWorker)
	minBooksPerWorker = 4
	if n := SetArrayWorkers(4); n < 4 {
		t.Fatalf("%d workers", n)
	}
	seeds := 10
	if testing.Short() {
		seeds = 2
	}
	for _, shape := range seqShapes {
		for seed := int64(1); seed <= int64(seeds); seed++ {
			compare(t, shape, seed, seqOpts{n: 3000})
			compare(t, shape, seed, seqOpts{n: 3000, exotic: true, stops: true, oco: true})
		}
	}
}

// Hash of the outputs with separate books.
func TestArrayTreeReferenceHash(t *testing.T) {
	h := sha256.New()
	for _, shape := range seqShapes {
		for seed := int64(1); seed <= 3; seed++ {
			SetArrayTree(false)
			fmt.Fprint(h, runSeq(shape, seed, seqOpts{n: 3000}))
			fmt.Fprint(h, runSeq(shape, seed, seqOpts{n: 1500, exotic: true, stops: true, oco: true}))
			fmt.Fprint(h, runSeq(shape, seed, seqOpts{n: 1500, exotic: true, stops: true}))
		}
	}
	t.Logf("reference hash %x", h.Sum(nil))
}

// Readers (REST handlers, metrics) while the matching goroutine works; for -race.
func TestArrayTreeConcurrentReaders(t *testing.T) {
	SetArrayTree(true)
	defer SetArrayTree(false)
	rng := rand.New(rand.NewSource(7))
	s := newSeqTree("scale", rng)
	var stop atomic.Bool
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g)))
			for !stop.Load() {
				b := s.books[r.Intn(len(s.books))]
				_ = b.GetBestBid() + b.GetBestAsk()
				_ = b.Depth()
				_ = b.String()
				_ = b.GetOrder(fmt.Sprintf("o%d", r.Intn(1000)))
				_, _ = b.CalculateMarketPrice(Buy, FromInt(3))
			}
		}(g)
	}
	for i := 0; i < 3000; i++ {
		id := fmt.Sprintf("o%d", i)
		switch rng.Intn(3) {
		case 0:
			s.books[0].Process(NewLimitOrder(id, Buy, FromInt(2), FromInt(1+rng.Intn(4)), GTC, ""))
		case 1:
			s.books[s.leaves[rng.Intn(len(s.leaves))]].Process(NewLimitOrder(id, Sell, FromInt(1), FromInt(1+rng.Intn(4)), GTC, ""))
		default:
			s.books[0].CancelOrder(fmt.Sprintf("o%d", rng.Intn(i+1)))
		}
	}
	stop.Store(true)
	wg.Wait()
}
