package matchingo

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
)

// scalePool builds the tree of the scalability test (scale_point.py, main.go) for n nodes;
// it returns the root and the node books.
func scalePool(n int) (*OrderBook, []*OrderBook) {
	books := map[string]*OrderBook{}
	ensure := func(key string, par *OrderBook) *OrderBook {
		if b, ok := books[key]; ok {
			return b
		}
		books[key] = NewOrderBook(key, par)
		return books[key]
	}
	var nodes []*OrderBook
	for i := 0; i < n; i++ {
		so := (i / 2) % 4
		b := ensure("G0", nil)
		b = ensure(fmt.Sprintf("G0|so=%d", so), b)
		b = ensure(fmt.Sprintf("G0|so=%d|su=%d", so, so), b)
		b = ensure(fmt.Sprintf("G0|so=%d|su=%d|sock=%d", so, so, so), b)
		b = ensure(fmt.Sprintf("G0|so=%d|su=%d|sock=%d|numa=%d", so, so, so, i+1), b)
		nodes = append(nodes, ensure(fmt.Sprintf("G0_%06d", i+1), b))
	}
	return books["G0"], nodes
}

// benchScale runs f for separate books, an array tree and an array tree with parallel
// passes (half of the cores), for each pool size
func benchScale(b *testing.B, f func(b *testing.B, root *OrderBook, nodes []*OrderBook)) {
	workers := SetArrayWorkers(runtime.GOMAXPROCS(0) / 2)
	for _, n := range []int{64, 1024, 16384} {
		for _, mode := range []string{"books", "array", fmt.Sprintf("array-workers=%d", workers)} {
			b.Run(fmt.Sprintf("nodes=%d/%s", n, mode), func(b *testing.B) {
				SetArrayTree(mode != "books")
				defer SetArrayTree(false)
				defer func(m int32) { minBooksPerWorker = m }(minBooksPerWorker)
				if mode == "array" {
					minBooksPerWorker = 1 << 30
				}
				root, nodes := scalePool(n)
				root.BuildArrayTree()
				f(b, root, nodes)
			})
		}
	}
}

// buy: a buy "anywhere" (in the root book) that rests
func BenchmarkScaleBuy(b *testing.B) {
	benchScale(b, func(b *testing.B, root *OrderBook, nodes []*OrderBook) {
		for i := 0; i < b.N; i++ {
			root.Process(NewLimitOrder(fmt.Sprint(i), Buy, FromInt(1), FromFloat(3.0), GTC, ""))
		}
	})
}

// sell: a node sold to the first of one large buy per node (partial fill); at most 1,024
// buys, as separate books need too much memory for more
func BenchmarkScaleSell(b *testing.B) {
	benchScale(b, func(b *testing.B, root *OrderBook, nodes []*OrderBook) {
		for i := range min(len(nodes), 1024) {
			root.Process(NewLimitOrder(fmt.Sprint("b", i), Buy, FromInt(250000), FromFloat(2.0), GTC, ""))
		}
		rng := rand.New(rand.NewSource(1))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			d, _ := nodes[rng.Intn(len(nodes))].Process(NewLimitOrder(fmt.Sprint(i), Sell, FromInt(1), FromFloat(2.0), GTC, ""))
			if len(d.Trades) != 2 {
				b.Fatal("no trade")
			}
		}
	})
}

// cancel: a resting buy "anywhere" cancelled, oldest first
func BenchmarkScaleCancel(b *testing.B) {
	benchScale(b, func(b *testing.B, root *OrderBook, nodes []*OrderBook) {
		for i := 0; i < b.N; i++ {
			root.Process(NewLimitOrder(fmt.Sprint(i), Buy, FromInt(1), FromFloat(2.0), GTC, ""))
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if root.CancelOrder(fmt.Sprint(i)) == nil {
				b.Fatal("not found")
			}
		}
	})
}
