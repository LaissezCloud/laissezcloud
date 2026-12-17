package matchingo

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"

	"github.com/nikolaydubina/fpdecimal"
)

// A long random sequence of requests on one tree, written out with all results and the
// final state of every book (levels, queues in time order, orders map). Used to compare
// array trees with separate books.

type seqTree struct {
	name   string
	books  []*OrderBook // in creation order; books[0] is the root
	leaves []int
	inner  []int
}

func (s *seqTree) add(name string, par int) int {
	var p *OrderBook
	if par >= 0 {
		p = s.books[par]
	}
	s.books = append(s.books, NewOrderBook(name, p))
	return len(s.books) - 1
}

// newSeqTree builds one of the tree shapes
func newSeqTree(shape string, rng *rand.Rand) *seqTree {
	s := &seqTree{name: shape}
	switch shape {
	case "single":
		s.add("root", -1)
	case "scale": // the pool of the scalability test (scale_point.py) with 64 nodes, built as in main.go
		idx := map[string]int{}
		ensure := func(key string, par int) int {
			if i, ok := idx[key]; ok {
				return i
			}
			idx[key] = s.add(key, par)
			return idx[key]
		}
		for i := 0; i < 64; i++ {
			so := (i / 2) % 4
			b := ensure("G0", -1)
			b = ensure(fmt.Sprintf("G0|so=%d", so), b)
			b = ensure(fmt.Sprintf("G0|so=%d|su=%d", so, so), b)
			b = ensure(fmt.Sprintf("G0|so=%d|su=%d|sock=%d", so, so, so), b)
			b = ensure(fmt.Sprintf("G0|so=%d|su=%d|sock=%d|numa=%d", so, so, so, i+1), b)
			ensure(fmt.Sprintf("G0_%06d", i+1), b)
		}
	case "groups": // as TestParallelUpdates, smaller
		s.add("root", -1)
		for g := 0; g < 8; g++ {
			gi := s.add(fmt.Sprintf("group%d", g), 0)
			for l := 0; l < 24; l++ {
				s.add(fmt.Sprintf("leaf%d-%d", g, l), gi)
			}
		}
	case "chain": // deeper than 16 levels, with side branches
		s.add("root", -1)
		prev := 0
		for d := 1; d < 22; d++ {
			if d%3 == 0 {
				s.add(fmt.Sprintf("side%d", d), prev)
			}
			prev = s.add(fmt.Sprintf("c%d", d), prev)
		}
	case "random": // irregular: leaves at different depths
		s.add("root", -1)
		frontier := []int{0}
		for len(s.books) < 120 && len(frontier) > 0 {
			p := frontier[0]
			frontier = frontier[1:]
			for k := rng.Intn(5); k > 0 && len(s.books) < 120; k-- {
				c := s.add(fmt.Sprintf("b%d", len(s.books)), p)
				if rng.Intn(3) > 0 {
					frontier = append(frontier, c)
				}
			}
		}
	default:
		panic(shape)
	}
	for i, b := range s.books {
		if len(b.Children) == 0 {
			s.leaves = append(s.leaves, i)
		} else {
			s.inner = append(s.inner, i)
		}
	}
	return s
}

// dumpArrayBook is set by arraytree_test.go: the state of a book of an array tree
var dumpArrayBook func(b *OrderBook) (string, bool)

// dumpBook writes the levels, the queues and the orders map of a book
func dumpBook(b *OrderBook) string {
	if dumpArrayBook != nil {
		if s, ok := dumpArrayBook(b); ok {
			return s
		}
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "%s%s", b.Name, b)
	for _, side := range []*OrderSide{b.asks, b.bids} {
		fmt.Fprintf(&sb, "len %d depth %d:", side.len, side.depth)
		for _, p := range side.orderedPrices.Slice() {
			q := side.prices[p]
			fmt.Fprintf(&sb, " [%s %s", p, q.Volume())
			for k := 0; k < q.Orders.Len(); k++ {
				o := q.Orders.At(k)
				fmt.Fprintf(&sb, " %s:%s:%s", o.ID(), o.Quantity(), o.Role())
			}
			sb.WriteString("]")
		}
		sb.WriteString("\n")
	}
	ids := make([]string, 0, len(b.orders))
	for id, o := range b.orders {
		ids = append(ids, fmt.Sprintf("%s:%s:%s", id, o.Quantity(), o.orderType))
	}
	sort.Strings(ids)
	fmt.Fprintf(&sb, "orders %v\n", ids)
	return sb.String()
}

type seqOpts struct {
	n      int  // requests
	exotic bool // market, IOC and FOK orders too
	stops  bool // and stop orders
	oco    bool // and OCO orders
}

// runSeq runs the sequence and returns its output; a panic ends it (and is written out)
func runSeq(shape string, seed int64, o seqOpts) (out string) {
	var sb strings.Builder
	rng := rand.New(rand.NewSource(seed))
	s := newSeqTree(shape, rng)
	pick := func(xs []int) int {
		if len(xs) == 0 {
			return 0
		}
		return xs[rng.Intn(len(xs))]
	}
	anyBook := func() int { return rng.Intn(len(s.books)) }
	buyBook := func() int {
		switch r := rng.Intn(10); {
		case r < 4:
			return 0
		case r < 8:
			return pick(s.inner)
		default:
			return pick(s.leaves)
		}
	}
	sellBook := func() int {
		if rng.Intn(10) < 8 {
			return pick(s.leaves)
		}
		return anyBook()
	}
	price := func() fpdecimal.Decimal { return FromInt(1 + rng.Intn(6)) }
	qty := func(max int) fpdecimal.Decimal { return FromInt(1 + rng.Intn(max)) }
	home := map[string]int{}
	var ids []string
	oldID := func() string {
		if len(ids) == 0 || rng.Intn(20) == 0 {
			return "none"
		}
		return ids[rng.Intn(len(ids))]
	}
	tif := func() TIF {
		if !o.exotic {
			return GTC
		}
		switch rng.Intn(10) {
		case 0:
			return IOC
		case 1:
			return FOK
		}
		return GTC
	}
	oco := func() string {
		if !o.oco || rng.Intn(6) > 0 {
			return ""
		}
		if rng.Intn(2) == 0 {
			return oldID()
		}
		return fmt.Sprintf("o%d", len(ids)+1+rng.Intn(3))
	}
	process := func(b int, ord *Order) {
		home[ord.ID()] = b
		done, err := s.books[b].Process(ord)
		if done != nil {
			fmt.Fprintf(&sb, "%s q=%s stored=%v\n", done, done.Quantity, done.Stored)
		}
		fmt.Fprintf(&sb, "err=%v\n", err)
	}
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(&sb, "PANIC\n")
			out = sb.String()
		}
	}()
	for i := 0; i < o.n; i++ {
		id := fmt.Sprintf("o%d", i)
		fmt.Fprintf(&sb, "%d ", i)
		r := rng.Intn(100)
		switch {
		case r < 35:
			b := buyBook()
			ids = append(ids, id)
			fmt.Fprintf(&sb, "buy %s @%s\n", id, s.books[b].Name)
			process(b, NewLimitOrder(id, Buy, qty(5), price(), tif(), oco()))
		case r < 62:
			b := sellBook()
			ids = append(ids, id)
			fmt.Fprintf(&sb, "sell %s @%s\n", id, s.books[b].Name)
			process(b, NewLimitOrder(id, Sell, qty(3), price(), tif(), oco()))
		case r < 74:
			id := oldID()
			b, ok := home[id]
			if !ok || rng.Intn(4) == 0 {
				b = anyBook()
			}
			c := s.books[b].CancelOrder(id)
			fmt.Fprintf(&sb, "cancel %s @%s: %v\n", id, s.books[b].Name, c)
		case r < 82: // replace: cancel and a new order under the same id
			id := oldID()
			b, ok := home[id]
			if !ok {
				b = anyBook()
			}
			c := s.books[b].CancelOrder(id)
			fmt.Fprintf(&sb, "replace %s @%s: %v\n", id, s.books[b].Name, c)
			if c != nil || rng.Intn(3) == 0 {
				if rng.Intn(2) == 0 {
					process(buyBook(), NewLimitOrder(id, Buy, qty(5), price(), GTC, ""))
				} else {
					process(sellBook(), NewLimitOrder(id, Sell, qty(3), price(), GTC, ""))
				}
			}
		case r < 92:
			b := anyBook()
			ob := s.books[b]
			id := oldID()
			mp, err := ob.CalculateMarketPrice(Side(rng.Intn(2)), qty(8))
			fmt.Fprintf(&sb, "read @%s: %v %v %v %s %v %v %v\n", ob.Name, ob.GetBestBid(), ob.GetBestAsk(),
				ob.GetOrder(id), id, ob.Depth(), mp, err)
		default:
			if !o.exotic {
				b := sellBook()
				ids = append(ids, id)
				fmt.Fprintf(&sb, "sell1 %s @%s\n", id, s.books[b].Name)
				process(b, NewLimitOrder(id, Sell, FromInt(1), price(), GTC, ""))
				continue
			}
			ids = append(ids, id)
			switch rng.Intn(3) {
			case 0:
				if !o.stops {
					b := sellBook()
					fmt.Fprintf(&sb, "ioc sell %s @%s\n", id, s.books[b].Name)
					process(b, NewLimitOrder(id, Sell, qty(3), price(), IOC, ""))
					break
				}
				b, side := buyBook(), Buy
				if rng.Intn(2) == 0 {
					b, side = sellBook(), Sell
				}
				fmt.Fprintf(&sb, "stop %s @%s\n", id, s.books[b].Name)
				process(b, NewStopLimitOrder(id, side, qty(3), price(), price(), oco()))
			case 1:
				b := buyBook()
				fmt.Fprintf(&sb, "market buy %s @%s\n", id, s.books[b].Name)
				if rng.Intn(3) == 0 {
					process(b, NewMarketQuoteOrder(id, Buy, qty(9)))
				} else {
					process(b, NewMarketOrder(id, Buy, qty(4)))
				}
			default:
				b := sellBook()
				fmt.Fprintf(&sb, "market sell %s @%s\n", id, s.books[b].Name)
				process(b, NewMarketOrder(id, Sell, qty(4)))
			}
		}
	}
	for _, b := range s.books {
		sb.WriteString(dumpBook(b))
	}
	return sb.String()
}
