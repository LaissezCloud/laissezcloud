package matchingo

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/nikolaydubina/fpdecimal"
)

// Array trees (SetArrayTree), for the scalability test. All order books of one tree lie in
// one array in post-order, the order in which appendLimitOrder links the books to an order,
// so the subtree of book i is the index range [first[i], i]. A buy rests in the books of the
// subtree of its home book, a sell in the books on the path from the root to its home. A book
// keeps only its price levels (price, number of orders, volume) and the tree keeps one map of
// its orders, so adding or removing a buy is one pass over a range of the array. Time
// priority: a buy is in one queue, that of its home and price, and the queue of a book at a
// price is the merge (by time) of the queues of the books on its path; a sell is in a queue
// of every book on its path. The results are the same as with separate books.

var (
	arrayMode atomic.Bool
	buildMu   sync.Mutex
)

// SetArrayTree selects array trees for the trees built after it. Call it before the first order.
func SetArrayTree(on bool) bool {
	arrayMode.Store(on)
	return on
}

type tree struct {
	mu     sync.RWMutex // the matching goroutine writes; REST handlers and metrics read
	books  []*OrderBook
	first  []int32 // the subtree of book i is [first[i], i]
	parent []int32 // -1 at the root
	depth  []int32 // 0 at the root
	bids   []bookSide
	asks   []bookSide
	own    [][]ownQueue // per book: the buys whose home it is, one queue per price
	orders map[string]*Order
	nodes  []qnode
	free   int32  // first free node, -1 if none
	seq    uint64 // orders stored so far
}

type bookRef struct {
	t *tree
	i int32
}

// bookSide is one side of one book: an OrderSide without queues
type bookSide struct {
	lv  []level // best price first
	len int     // OrderSide.len
}

type level struct {
	price, volume fpdecimal.Decimal
	count         int32 // orders in the queue of this book
	head, tail    int32 // asks: the queue of this book (bids: see own)
}

type ownQueue struct {
	price      fpdecimal.Decimal
	head, tail int32
}

type qnode struct {
	prev, next int32
	o          *Order
}

// a separate OrderBook would dereference a nil OrderQueue here
const errNoLevel = "matchingo: no price level for the order"

// arr returns the array tree of ob, built at first use; nil without SetArrayTree(true)
func (ob *OrderBook) arr() *bookRef {
	if r := ob.at.Load(); r != nil || !arrayMode.Load() {
		return r
	}
	buildMu.Lock()
	defer buildMu.Unlock()
	if ob.at.Load() == nil {
		root := ob
		for root.Parent != nil {
			root = root.Parent
		}
		buildTree(root)
	}
	return ob.at.Load()
}

// BuildArrayTree builds the array tree of ob now rather than at its first use.
func (ob *OrderBook) BuildArrayTree() bool {
	return ob.arr() != nil
}

func buildTree(root *OrderBook) {
	t := &tree{orders: map[string]*Order{}, free: -1}
	var visit func(b *OrderBook, d int32) int32
	visit = func(b *OrderBook, d int32) int32 {
		first := int32(len(t.books))
		kids := make([]int32, 0, len(b.Children))
		for _, c := range b.Children {
			kids = append(kids, visit(c, d+1))
		}
		i := int32(len(t.books))
		t.books = append(t.books, b)
		t.first = append(t.first, first)
		t.parent = append(t.parent, -1)
		t.depth = append(t.depth, d)
		for _, k := range kids {
			t.parent[k] = i
		}
		return i
	}
	visit(root, 0)
	n := len(t.books)
	t.bids, t.asks, t.own = make([]bookSide, n), make([]bookSide, n), make([][]ownQueue, n)
	bl, al := make([]level, 2*n), make([]level, 2*n) // room for two levels per book
	for i := range n {
		t.bids[i].lv = bl[2*i : 2*i : 2*i+2]
		t.asks[i].lv = al[2*i : 2*i : 2*i+2]
	}
	refs := make([]bookRef, n)
	for i, b := range t.books {
		refs[i] = bookRef{t, int32(i)}
		b.at.Store(&refs[i])
	}
}

// dropArrayTree: a book was added below par; its tree is built again at first use
func dropArrayTree(par *OrderBook) {
	buildMu.Lock()
	defer buildMu.Unlock()
	r := par.at.Load()
	if r == nil {
		return
	}
	if r.t.seq > 0 {
		panic("matchingo: order book added to an array tree that has had orders")
	}
	for _, b := range r.t.books {
		b.at.Store(nil)
	}
}

// ---- queues

func (t *tree) newNode(o *Order) int32 {
	n := t.free
	if n >= 0 {
		t.free = t.nodes[n].next
	} else {
		n = int32(len(t.nodes))
		t.nodes = append(t.nodes, qnode{})
	}
	t.nodes[n] = qnode{prev: -1, next: -1, o: o}
	return n
}

func (t *tree) pushBack(head, tail *int32, n int32) {
	if *tail < 0 {
		*head = n
	} else {
		t.nodes[*tail].next = n
		t.nodes[n].prev = *tail
	}
	*tail = n
}

func (t *tree) unlink(head, tail *int32, n int32) {
	nd := &t.nodes[n]
	if nd.prev < 0 {
		*head = nd.next
	} else {
		t.nodes[nd.prev].next = nd.next
	}
	if nd.next < 0 {
		*tail = nd.prev
	} else {
		t.nodes[nd.next].prev = nd.prev
	}
	*nd = qnode{next: t.free}
	t.free = n
}

// ---- levels

// findLevel returns the index of price p in lv, or where it would be inserted
func findLevel(lv []level, p fpdecimal.Decimal, bid bool) (int, bool) {
	lo, hi := 0, len(lv)
	for hi-lo > 8 {
		m := int(uint(lo+hi) >> 1)
		if bid && lv[m].price.GreaterThan(p) || !bid && lv[m].price.LessThan(p) {
			lo = m + 1
		} else {
			hi = m + 1
		}
	}
	for k := lo; k < hi; k++ {
		if lv[k].price == p {
			return k, true
		}
		if bid && lv[k].price.LessThan(p) || !bid && lv[k].price.GreaterThan(p) {
			return k, false
		}
	}
	return hi, false
}

// add counts an order at price p, quantity q (OrderSide.Append)
func (s *bookSide) add(p, q fpdecimal.Decimal, bid bool) *level {
	s.len++
	if len(s.lv) > 0 && s.lv[0].price == p {
		l := &s.lv[0]
		l.count++
		l.volume = l.volume.Add(q)
		return l
	}
	k, ok := findLevel(s.lv, p, bid)
	if !ok {
		s.lv = append(s.lv, level{})
		copy(s.lv[k+1:], s.lv[k:])
		s.lv[k] = level{price: p, head: -1, tail: -1}
	}
	l := &s.lv[k]
	l.count++
	l.volume = l.volume.Add(q)
	return l
}

func (s *bookSide) find(p fpdecimal.Decimal, bid bool) int {
	if len(s.lv) > 0 && s.lv[0].price == p {
		return 0
	}
	k, ok := findLevel(s.lv, p, bid)
	if !ok {
		return -1
	}
	return k
}

// take uncounts an order at price p, quantity q that is in the queue (OrderSide.Remove)
func (s *bookSide) take(p, q fpdecimal.Decimal, bid bool) {
	k := s.find(p, bid)
	if k < 0 {
		panic(errNoLevel)
	}
	l := &s.lv[k]
	l.volume = l.volume.Sub(q)
	l.count--
	if l.count == 0 {
		s.lv = append(s.lv[:k], s.lv[k+1:]...)
	}
	s.len--
}

// lessVolume is OrderSide.UpdateVolume
func (s *bookSide) lessVolume(p, q fpdecimal.Decimal, bid bool) {
	k := s.find(p, bid)
	if k < 0 {
		panic(errNoLevel)
	}
	s.lv[k].volume = s.lv[k].volume.Sub(q)
}

func (t *tree) side(i int32, s Side) *bookSide {
	if s == Buy {
		return &t.bids[i]
	}
	return &t.asks[i]
}

func (s *bookSide) count(p fpdecimal.Decimal, bid bool) int32 {
	if k := s.find(p, bid); k >= 0 {
		return s.lv[k].count
	}
	return 0
}

// ---- orders and their books

// path returns the books from the root to h
func (t *tree) path(h int32, buf []int32) []int32 {
	n := int(t.depth[h]) + 1
	var p []int32
	if cap(buf) >= n {
		p = buf[:n]
	} else {
		p = make([]int32, n)
	}
	for b, k := h, n-1; k >= 0; b, k = t.parent[b], k-1 {
		p[k] = b
	}
	return p
}

// inSet: book i is one of the books of o (its Link list)
func (t *tree) inSet(o *Order, i int32) bool {
	h := o.home
	switch {
	case o.IsStopOrder():
		return i == h
	case o.side == Buy:
		return t.first[h] <= i && i <= h
	default:
		return t.first[i] <= h && h <= i
	}
}

// mapped: o is in the orders map of book i (and, unless a stop order, in its queue)
func (t *tree) mapped(o *Order, i int32) bool {
	if o.at != t || !t.inSet(o, i) {
		return false
	}
	if o.gone != nil {
		if _, g := o.gone[i]; g {
			return false
		}
	}
	return true
}

// eachBook calls f for the books of o in the order of its Link list
func (t *tree) eachBook(o *Order, f func(int32)) {
	h := o.home
	if o.side == Buy {
		for b := t.first[h]; b <= h; b++ {
			f(b)
		}
		return
	}
	var buf [16]int32
	for _, b := range t.path(h, buf[:]) {
		f(b)
	}
}

func (t *tree) getOrder(i int32, id string) *Order {
	for o := t.orders[id]; o != nil; o = o.sameID {
		if t.mapped(o, i) {
			return o
		}
	}
	return nil
}

// insert adds o to the orders map; another resting order with the same id must not share a book
func (t *tree) insert(o *Order) {
	for e := t.orders[o.id]; e != nil; e = e.sameID {
		overlap := false
		t.eachBook(o, func(b int32) { overlap = overlap || t.mapped(e, b) })
		if overlap || e == o {
			panic(fmt.Sprintf("matchingo: order id %q already rests in one of its books; array trees need distinct ids there", o.id))
		}
	}
	o.sameID = t.orders[o.id]
	t.orders[o.id] = o
}

// finish: o is in no book any more
func (t *tree) finish(o *Order) {
	if t.orders[o.id] == o {
		if o.sameID == nil {
			delete(t.orders, o.id)
		} else {
			t.orders[o.id] = o.sameID
		}
	} else {
		for e := t.orders[o.id]; e != nil; e = e.sameID {
			if e.sameID == o {
				e.sameID = o.sameID
				break
			}
		}
	}
	if o.side == Buy && o.IsLimitOrder() {
		own := t.own[o.home]
		for k := range own {
			if own[k].price == o.price {
				t.unlink(&own[k].head, &own[k].tail, o.node)
				if own[k].head < 0 {
					t.own[o.home] = append(own[:k], own[k+1:]...)
				}
				break
			}
		}
	}
	o.at, o.gone, o.sameID = nil, nil, nil
}

// unmap removes o from the orders map of book i
func (t *tree) unmap(o *Order, i int32) {
	if o.gone == nil {
		o.gone = map[int32]struct{}{}
	}
	o.gone[i] = struct{}{}
	o.live--
	if o.live == 0 {
		t.finish(o)
	}
}

func (t *tree) appendLimitOrder(h int32, o *Order) {
	if !o.IsLimitOrder() {
		panic("order has not LIMIT type")
	}
	o.at, o.home, o.gone = t, h, nil
	t.insert(o)
	o.SetMaker()
	t.seq++
	o.seq = t.seq
	p, q := o.price, o.quantity
	if o.side == Buy {
		lo := t.first[h]
		t.addBids(lo, h, p, q)
		o.live = h - lo + 1
		k := 0
		for k < len(t.own[h]) && t.own[h][k].price != p {
			k++
		}
		if k == len(t.own[h]) {
			t.own[h] = append(t.own[h], ownQueue{price: p, head: -1, tail: -1})
		}
		o.node = t.newNode(o)
		t.pushBack(&t.own[h][k].head, &t.own[h][k].tail, o.node)
		return
	}
	o.pnodes = make([]int32, t.depth[h]+1)
	for b := h; b >= 0; b = t.parent[b] {
		l := t.asks[b].add(p, q, false)
		n := t.newNode(o)
		t.pushBack(&l.head, &l.tail, n)
		o.pnodes[t.depth[b]] = n
	}
	o.live = t.depth[h] + 1
}

// passes over the bids of the books lo..hi, in parallel with SetArrayWorkers

func (t *tree) addBids(lo, hi int32, p, q fpdecimal.Decimal) {
	eachRange(lo, hi, func(lo, hi int32) {
		bids := t.bids[lo : hi+1]
		for j := range bids {
			bids[j].add(p, q, true)
		}
	})
}

func (t *tree) takeBids(lo, hi int32, p, q fpdecimal.Decimal) {
	eachRange(lo, hi, func(lo, hi int32) {
		bids := t.bids[lo : hi+1]
		for j := range bids {
			bids[j].take(p, q, true)
		}
	})
}

func (t *tree) lessBidVolume(lo, hi int32, p, q fpdecimal.Decimal) {
	eachRange(lo, hi, func(lo, hi int32) {
		bids := t.bids[lo : hi+1]
		for j := range bids {
			bids[j].lessVolume(p, q, true)
		}
	})
}

// removeAll removes o from all its books; o is in all of them
func (t *tree) removeAll(o *Order) {
	h, p, q := o.home, o.price, o.quantity
	if o.side == Buy {
		t.takeBids(t.first[h], h, p, q)
	} else {
		for b := h; b >= 0; b = t.parent[b] {
			s := &t.asks[b]
			if k := s.find(p, false); k >= 0 {
				l := &s.lv[k]
				t.unlink(&l.head, &l.tail, o.pnodes[t.depth[b]])
			}
			s.take(p, q, false)
		}
	}
	t.finish(o)
}

// updateVolume is updateVolumeOfOrder in all books of o
func (t *tree) updateVolume(o *Order) {
	h, p, q := o.home, o.price, o.quantity
	if o.side == Buy {
		t.lessBidVolume(t.first[h], h, p, q)
		return
	}
	for b := h; b >= 0; b = t.parent[b] {
		t.asks[b].lessVolume(p, q, false)
	}
}

// deleteOrder is OrderBook.deleteOrder for book i
func (t *tree) deleteOrder(i int32, o *Order) *Order {
	queued := t.mapped(o, i)
	if queued {
		t.unmap(o, i)
	}
	queued = queued && !o.IsStopOrder()
	bid := o.side == Buy
	s := t.side(i, o.side)
	k := s.find(o.price, bid)
	if k < 0 {
		panic(errNoLevel)
	}
	if queued {
		l := &s.lv[k]
		if !bid {
			t.unlink(&l.head, &l.tail, o.pnodes[t.depth[i]])
		}
		l.volume = l.volume.Sub(o.quantity)
		l.count--
		if l.count == 0 {
			s.lv = append(s.lv[:k], s.lv[k+1:]...)
		}
	}
	s.len--
	return o
}

func (t *tree) deleteOrderByID(i int32, id string) *Order {
	o := t.getOrder(i, id)
	if o == nil {
		return nil
	}
	return t.deleteOrder(i, o)
}

// front is the first order in the queue of book i at price p on side s
func (t *tree) front(i int32, s Side, p fpdecimal.Decimal) *Order {
	if s == Sell {
		bs := &t.asks[i]
		return t.nodes[bs.lv[bs.find(p, false)].head].o
	}
	var best *Order
	for a := i; a >= 0; a = t.parent[a] {
		for _, q := range t.own[a] {
			if q.price != p {
				continue
			}
			for n := q.head; n >= 0; n = t.nodes[n].next {
				o := t.nodes[n].o
				if o.gone == nil || t.mapped(o, i) {
					if best == nil || o.seq < best.seq {
						best = o
					}
					break
				}
			}
			break
		}
	}
	return best
}

// ---- matching, as in orderbook.go

func (t *tree) cancelOrder(i int32, orderID string) *Order {
	order := t.getOrder(i, orderID)
	if order == nil {
		return nil
	}

	order.Cancel()

	if order.IsStopOrder() {
		t.books[i].Stop.Remove(order)
		t.unmap(order, i)
	} else if order.gone == nil {
		t.removeAll(order)
		if order.oco != "" {
			t.eachBook(order, func(b int32) { delete(t.books[b].OCO, orderID) })
		}
	} else {
		t.eachBook(order, func(b int32) {
			t.deleteOrder(b, order)
			if order.oco != "" {
				delete(t.books[b].OCO, orderID)
			}
		})
	}

	return order
}

func (t *tree) process(i int32, order *Order) (done *Done, err error) {
	if order.IsMarketOrder() {
		return t.processMarketOrder(i, order)
	}

	if order.IsLimitOrder() {
		return t.processLimitOrder(i, order)
	}

	if order.IsStopOrder() {
		return t.processStopOrder(i, order)
	}

	panic("unrecognized order type")
}

func bestPrice(s *bookSide) fpdecimal.Decimal {
	if len(s.lv) == 0 {
		panic(errNoLevel)
	}
	return s.lv[0].price
}

func opposite(s Side) Side {
	if s == Buy {
		return Sell
	}
	return Buy
}

func (t *tree) processMarketOrder(i int32, marketOrder *Order) (done *Done, err error) {
	quantity := marketOrder.quantity

	if quantity.LessThanOrEqual(fpdecimal.Zero) {
		return nil, ErrInvalidQuantity
	}

	opp := opposite(marketOrder.Side())
	side := t.side(i, opp)

	done = newDone(marketOrder)

	for quantity.GreaterThan(fpdecimal.Zero) && side.len > 0 {
		p := bestPrice(side)
		if marketOrder.IsQuote() {
			quantity = t.processQueue(i, opp, p, quantity.Div(p), done).Mul(p)
		} else {
			quantity = t.processQueue(i, opp, p, quantity, done)
		}
	}

	done.setLeftQuantity(&quantity)

	if done.Left.GreaterThan(fpdecimal.Zero) {
		marketOrder.Cancel()
		done.appendCanceled(marketOrder)
	}

	return done, nil
}

func (t *tree) processLimitOrder(i int32, limitOrder *Order) (done *Done, err error) {

	quantity := limitOrder.Quantity()

	if t.getOrder(i, limitOrder.ID()) != nil {
		return nil, ErrOrderExists
	}

	opp := opposite(limitOrder.Side())
	side := t.side(i, opp)
	comparator := limitOrder.price.LessThanOrEqual
	if limitOrder.Side() == Buy {
		comparator = limitOrder.price.GreaterThanOrEqual
	}

	done = newDone(limitOrder)

	if t.checkOCO(i, limitOrder, done) {
		return
	}

	if limitOrder.TIF() == FOK {
		if !side.canOrderBeFilled(limitOrder.Side(), limitOrder.price, quantity) {
			limitOrder.Cancel()
			done.appendCanceled(limitOrder)
			return
		}
	}

	for quantity.GreaterThan(fpdecimal.Zero) && side.len > 0 && comparator(bestPrice(side)) {
		quantity = t.processQueue(i, opp, bestPrice(side), quantity, done)
	}

	done.setLeftQuantity(&quantity)

	if done.Left.GreaterThan(fpdecimal.Zero) || done.Processed.Equal(fpdecimal.Zero) {
		if done.Left.GreaterThan(fpdecimal.Zero) {
			limitOrder.SetQuantity(done.Left)
		} else {
			limitOrder.SetQuantity(done.Quantity)
		}
		t.appendLimitOrder(i, limitOrder)
		done.Stored = true
	} else {
		t.appendToOCO(i, limitOrder, done)
	}

	if limitOrder.TIF() == IOC && quantity.GreaterThan(fpdecimal.Zero) {
		limitOrder.SetTaker()
		done.appendCanceled(t.cancelOrder(i, limitOrder.ID()))
		done.Stored = false
	}

	return
}

func (t *tree) processStopOrder(i int32, stopOrder *Order) (done *Done, err error) {
	t.books[i].Stop.Append(stopOrder)
	if t.getOrder(i, stopOrder.ID()) != stopOrder {
		stopOrder.at, stopOrder.home, stopOrder.gone, stopOrder.live = t, i, nil, 1
		t.insert(stopOrder)
		t.seq++
		stopOrder.seq = t.seq
	}
	done = newDone(stopOrder)
	return
}

func (t *tree) activateStopOrders(i int32, price fpdecimal.Decimal) []*Order {
	var activated []*Order
	orders := t.books[i].Stop.Activate(price)
	for _, order := range orders {
		order.ActivateStopOrder()
		// the new order takes the place of the stop order in the map of book i
		if s := t.getOrder(i, order.ID()); s != nil && s.IsStopOrder() {
			t.unmap(s, i)
		}
		order.at, order.gone, order.pnodes, order.sameID = nil, nil, nil, nil
		t.appendLimitOrder(i, &order)
		activated = append(activated, &order)
	}

	return activated
}

func (t *tree) processQueue(i int32, s Side, price, quantity fpdecimal.Decimal, done *Done) fpdecimal.Decimal {
	touch := false
	side := t.side(i, s)
	bid := s == Buy

	for quantity.GreaterThan(fpdecimal.Zero) && side.count(price, bid) > 0 {
		touch = true
		o := t.front(i, s, price)
		orderQuantity := o.Quantity()
		if quantity.LessThan(orderQuantity) {
			done.appendOrder(o, quantity, price)
			o.DecreaseQuantity(quantity)
			t.updateVolume(o)
			quantity = fpdecimal.Zero
		} else {
			if o.oco == "" && o.gone == nil {
				t.removeAll(o)
			} else {
				t.eachBook(o, func(b int32) {
					t.appendToOCO(b, o, done)
					t.deleteOrder(b, o)
				})
			}
			done.appendOrder(o, orderQuantity, price)
			quantity = quantity.Sub(orderQuantity)
		}
	}

	if touch {
		for _, activatedOrder := range t.activateStopOrders(i, price) {
			done.appendActivated(activatedOrder)
		}
	}

	return quantity
}

func (t *tree) checkOCO(i int32, order *Order, done *Done) bool {
	if order.oco == "" {
		return false
	}
	ob := t.books[i]
	if _, ok := ob.OCO[order.ID()]; !ok {
		return false
	}

	delete(ob.OCO, order.ID())

	t.cancelOCO(i, order.ID(), done)

	return true
}

func (t *tree) appendToOCO(i int32, order *Order, done *Done) {
	if order.oco == "" {
		return
	}
	t.books[i].OCO[order.OCO()] = struct{}{}

	t.cancelOCO(i, order.OCO(), done)
}

func (t *tree) cancelOCO(i int32, orderID string, done *Done) {
	ob := t.books[i]
	canceledOrder := ob.deleteStopOrderByID(orderID)
	if canceledOrder != nil {
		canceledOrder.Cancel()
		delete(ob.OCO, orderID)
		done.appendCanceled(canceledOrder)
	}

	canceledOrder = t.deleteOrderByID(i, orderID)
	if canceledOrder != nil {
		canceledOrder.Cancel()
		delete(ob.OCO, orderID)
		done.appendCanceled(canceledOrder)
	}
}

// ---- reading

func (s *bookSide) canOrderBeFilled(side Side, priceLevel, quantity fpdecimal.Decimal) bool {
	if s.len == 0 {
		return false
	}
	volume := fpdecimal.Zero
	for _, l := range s.lv {
		ok := l.price.GreaterThanOrEqual(priceLevel)
		if side == Buy {
			ok = l.price.LessThanOrEqual(priceLevel)
		}
		if ok && volume.LessThan(quantity) {
			volume = volume.Add(l.volume)
		} else {
			break
		}
	}
	return volume.GreaterThanOrEqual(quantity)
}

func (r *bookRef) calculateMarketPrice(side Side, quantity fpdecimal.Decimal) (price fpdecimal.Decimal, err error) {
	r.t.mu.RLock()
	defer r.t.mu.RUnlock()
	price = fpdecimal.Zero
	s := r.t.side(r.i, opposite(side))
	for k := 0; quantity.GreaterThan(fpdecimal.Zero) && k < len(s.lv); k++ {
		levelVolume, levelPrice := s.lv[k].volume, s.lv[k].price
		if quantity.GreaterThanOrEqual(levelVolume) {
			price = price.Add(levelPrice.Mul(levelVolume))
			quantity = quantity.Sub(levelVolume)
		} else {
			price = price.Add(levelPrice.Mul(quantity))
			quantity = fpdecimal.Zero
			break
		}
	}
	if quantity.GreaterThan(fpdecimal.Zero) {
		err = ErrInsufficientQuantity
	}
	return
}

func (r *bookRef) best(s Side) float64 {
	r.t.mu.RLock()
	defer r.t.mu.RUnlock()
	if bs := r.t.side(r.i, s); len(bs.lv) > 0 {
		return bs.lv[0].price.Float64()
	}
	return 0.0
}

func (r *bookRef) depth() *Depth {
	r.t.mu.RLock()
	defer r.t.mu.RUnlock()
	d := &Depth{Ask: map[string]string{}, Bid: map[string]string{}}
	for _, l := range r.t.asks[r.i].lv {
		d.Ask[l.price.String()] = l.volume.String()
	}
	for _, l := range r.t.bids[r.i].lv {
		d.Bid[l.price.String()] = l.volume.String()
	}
	return d
}

func (s *bookSide) String() string {
	sb := strings.Builder{}
	for _, l := range s.lv {
		sb.WriteString(fmt.Sprintf("\n%s -> orders: %d, volume: %s", l.price, l.count, l.volume))
	}
	return sb.String()
}

func (r *bookRef) String() string {
	r.t.mu.RLock()
	defer r.t.mu.RUnlock()
	builder := strings.Builder{}
	builder.WriteString("Ask:")
	builder.WriteString(r.t.asks[r.i].String())
	builder.WriteString("\n")
	builder.WriteString("Bid:")
	builder.WriteString(r.t.bids[r.i].String())
	builder.WriteString("\n")
	return builder.String()
}

func (r *bookRef) getOrder(id string) *Order {
	r.t.mu.RLock()
	defer r.t.mu.RUnlock()
	return r.t.getOrder(r.i, id)
}

func (r *bookRef) process(order *Order) (*Done, error) {
	r.t.mu.Lock()
	defer r.t.mu.Unlock()
	return r.t.process(r.i, order)
}

func (r *bookRef) cancelOrder(id string) *Order {
	r.t.mu.Lock()
	defer r.t.mu.Unlock()
	return r.t.cancelOrder(r.i, id)
}
