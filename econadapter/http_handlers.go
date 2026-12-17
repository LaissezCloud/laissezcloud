package ea

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// handleSpendReq returns current spend rate.
func (e *EA) handleSpendReq() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		span.SetName("handle_spend_request")
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		costPerTimeNow := e.BillingSnapshot()
		w.Header().Set("Content-Type", "application/json")

		if err := json.NewEncoder(w).Encode(costPerTimeNow); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
}

// OpenBuys is the number of this tenant's grow requests still alive: queued in
// the EA or resting as an open BUY order at the market (as of the last loop
// pass). Tenants use it to release pending-grow counts for requests that were
// lost or refused.
func (e *EA) OpenBuys() int {
	n := e.growQ.len()
	e.orderMu.RLock()
	defer e.orderMu.RUnlock()
	for oid := range e.openOrders {
		if d, ok := e.orderDetail[oid]; ok && d.Side == "BUY" {
			n++
		}
	}
	return n
}

// OpenBuysByType is OpenBuys split by machine type ("H100_0001" counts as
// "H100"), so a tenant can see which of its requests are still waiting and
// request only the types that have none, keeping its place for the rest.
func (e *EA) OpenBuysByType() map[string]int {
	out := map[string]int{}
	for _, t := range e.growQ.types() {
		out[strings.SplitN(t, "_", 2)[0]]++
	}
	e.orderMu.RLock()
	defer e.orderMu.RUnlock()
	for oid := range e.openOrders {
		if d, ok := e.orderDetail[oid]; ok && d.Side == "BUY" {
			out[strings.SplitN(d.Instrument, "_", 2)[0]]++
		}
	}
	return out
}

func (e *EA) handleOpenBuysByType() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(e.OpenBuysByType())
	}
}

func (e *EA) handleOpenBuys() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(e.OpenBuys())
	}
}

// handleEnqueue enqueues grow/shrink requests.
func (e *EA) handleEnqueue(q *safeQueue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var payload []NodeSpec
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		now := time.Now()
		for _, n := range payload {
			log.Printf("[EA enqueue] app=%s node=%s locality=%s relto=%s", e.opts.AppName, n.NodeType, n.Locality, n.RelTo)
			q.checkNpush(queued{node: n, arrivedAt: now})
		}
		w.WriteHeader(http.StatusAccepted)
		if e.opts.StepDriven {
			return // processed by the tenant's /step at the end of this tick
		}
		// Poke the main loop (non-blocking)
		select {
		case e.pokeCh <- struct{}{}:
		default:
		}
	}
}

// handleStep runs one step of the main loop (StepDriven mode) and answers
// when it is done, so the tenant's next tick starts after it.
func (e *EA) handleStep() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !e.opts.StepDriven {
			w.WriteHeader(http.StatusConflict)
			return
		}
		done := make(chan struct{})
		select {
		case e.stepCh <- done:
		case <-r.Context().Done():
			return
		case <-e.ctx.Done():
			return
		}
		select {
		case <-done:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}
}

type filledNodeReq struct {
	OrderID        string `json:"order_id"`
	InstrumentName string `json:"instrument"`
}

type NodeEvent struct {
	Ts      int64  `json:"ts"`
	Event   string `json:"event"`
	Machine string `json:"machine"`
}

func logNodeEvent(event, machine string) {
	b, err := json.Marshal(NodeEvent{
		Ts:      time.Now().UnixMilli(),
		Event:   event,
		Machine: machine,
	})
	if err != nil {
		log.Printf("[ERROR] failed to marshal node event: %v", err)
		return
	}
	fmt.Println(string(b))
}

func (e *EA) handleGrowSuccess() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		span.SetName("handle_grow_success")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var got filledNodeReq
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		if got.InstrumentName != "" {
			turn, done := e.noticeTurn(got.InstrumentName)
			defer done()
			e.orderMu.Lock()
			orderInfo := e.orderDetail[got.OrderID]
			// filled: no longer open, so the repricer leaves it alone
			delete(e.openOrders, got.OrderID)
			e.orderMu.Unlock()
			book, _ := e.fetchBookExcludingOwn(r.Context(), got.InstrumentName)
			// Give the app a brief protected window so async node.added handling can
			// establish any simulator-side reconfiguration state before auto-shrink
			// pricing evaluates the fresh holding.
			protectedUntil := time.Now().Add(1 * time.Second)
			e.holdMu.Lock()
			e.Holdings[got.InstrumentName] = HeldNode{
				ob:           book,
				shrkInProg:   false,
				protectUntil: protectedUntil,
				protectStep:  e.steps.Load() + e.every,
			}
			e.holdMu.Unlock()
			log.Printf("[DEBUG] Added %s to holdings with %s", got.InstrumentName, orderInfo.Locality)
			logNodeEvent("add", got.InstrumentName)
			e.ledger(r.Context(), "node_added", map[string]any{"instrument": got.InstrumentName, "order_id": got.OrderID, "best_bid": book.BestBid, "best_ask": book.BestAsk})
			// The filled order's own record carries the scope it was requested
			// at; the tenant learns that much about the node's placement.
			// The market fills an order that matches at once before its POST
			// returns, so the fill can arrive before submitBuy has recorded
			// the order's scope. Answer the market first (it
			// may be waiting on this reply to answer the order POST), then
			// wait briefly for the record. Bounded: the fill may name the
			// counterparty's order, which is never recorded here. A node
			// taken back meanwhile is announced after node.added (noticeTurn).
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			e.waitOrderDetail(got.OrderID, orderDetailWait)
			<-turn
			e.emitNewNodeEvent(got.InstrumentName, book, got.OrderID)
			e.logHoldingsSnapshot("grow_success")
		}
	}
}

func (e *EA) handleShrinkSuccess() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		span.SetName("handle_shrink_success")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var got filledNodeReq
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		if got.InstrumentName != "" {
			turn, done := e.noticeTurn(got.InstrumentName)
			defer done()
			book, _ := e.fetchBook(r.Context(), got.InstrumentName, nil)
			e.holdMu.Lock()
			delete(e.Holdings, got.InstrumentName)
			e.holdMu.Unlock()
			log.Printf("[DEBUG] Removed %s from holdings", got.InstrumentName)
			logNodeEvent("remove", got.InstrumentName)
			e.ledger(r.Context(), "node_removed", map[string]any{"instrument": got.InstrumentName, "order_id": got.OrderID, "best_bid": book.BestBid, "best_ask": book.BestAsk})
			select {
			case <-turn:
			default: // the node's fill is still being announced: answer the market first
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-turn
			}
			// ocaGroupRef is "" here.
			e.emitRemovedNodeEvent(got.InstrumentName, book)
			e.logHoldingsSnapshot("shrink_success")
		}
	}
}

// noticeTurn keeps the market's notices about one node in the order they came
// in. A fill is answered before it is announced to the tenant, so the notice
// that the node is taken back (preemption) can arrive in between; announced
// first, it would leave the tenant with a node it no longer has. The caller
// waits for turn before it announces, and calls done when it has.
func (e *EA) noticeTurn(node string) (turn <-chan struct{}, done func()) {
	mine := make(chan struct{})
	e.noticeMu.Lock()
	defer e.noticeMu.Unlock()
	prev, ok := e.noticeTail[node]
	if !ok {
		prev = make(chan struct{})
		close(prev)
	}
	if e.noticeTail == nil {
		e.noticeTail = map[string]chan struct{}{}
	}
	e.noticeTail[node] = mine
	return prev, func() { close(mine) }
}

// orderDetailWait bounds how long a fill waits for its order's record.
const orderDetailWait = 300 * time.Millisecond

// waitOrderDetail returns once orderDetail holds orderID, or after d.
func (e *EA) waitOrderDetail(orderID string, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for {
		e.orderMu.RLock()
		_, ok := e.orderDetail[orderID]
		e.orderMu.RUnlock()
		if ok {
			return true
		}
		if time.Now().After(deadline) {
			log.Printf("[fill] order %s: no order record after %v (counterparty's id?); node.added carries no scope", orderID, d)
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}
