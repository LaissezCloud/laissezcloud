package ea

import (
	"context"
	"fmt"
	"log"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func orderBookLookupInfo(instrument string, linfo *LocalityInfo) *LocalityInfo {
	if linfo != nil {
		return linfo
	}
	// Generic type-level lookups (e.g. H100/A100) should use Anywhere books.
	// Exact node-name lookups (e.g. H100_0001) must keep empty locality.
	if !strings.Contains(instrument, "_") {
		return &LocalityInfo{Locality: "Anywhere"}
	}
	return nil
}

func (e *EA) run() {
	if e.opts.StepDriven {
		e.runStepped()
		return
	}
	ticker := time.NewTicker(e.opts.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			// time-based kick
		case <-e.pokeCh:
			// immediate kick after enqueue
		}

		e.pass()
	}
}

// pass is one run of the main loop: grows, shrinks, reprice, price breach.
func (e *EA) pass() {
	// 1) Process grows
	e.processGrow(e.ctx)
	// 2) Process shrinks
	e.processShrink(e.ctx)
	// 3) Reprice active orders
	e.repriceOpenOrders(e.ctx)
	// 4) Check Price Breach
	e.updatePrices(e.ctx)
}

// runStepped runs the main loop on the tenant's tick grid. The simulator
// calls /step once per tick, at the end of the tick's work, and waits for it:
// a full pass runs at steps 0, every, 2*every, ... and in any step in which
// the tenant queued a grow or shrink, always on the state of a finished tick.
func (e *EA) runStepped() {
	for {
		select {
		case <-e.ctx.Done():
			return
		case done := <-e.stepCh:
			if e.stepDue(e.steps.Add(1)) {
				if e.passFn != nil {
					e.passFn()
				} else {
					e.pass()
				}
			}
			close(done)
		}
	}
}

// stepDue: step n (1-based) runs a pass when requests are queued or on the
// regular cadence (n = 1, 1+every, ...).
func (e *EA) stepDue(n int64) bool {
	return e.growQ.len() > 0 || e.shrkQ.len() > 0 || (n-1)%e.every == 0
}

// stepPeriod is the number of simulator ticks per regular EA pass.
func stepPeriod(opts Options) int64 {
	if opts.StepPeriod > 0 {
		return int64(opts.StepPeriod)
	}
	tickMs := 100.0
	if v, err := strconv.ParseFloat(strings.TrimSpace(os.Getenv("LFC_SIM_TICK_MS")), 64); err == nil && v > 0 {
		tickMs = v
	}
	n := int64(math.Round(float64(opts.TickInterval.Milliseconds()) / tickMs))
	if n < 1 {
		n = 1
	}
	return n
}

// protectedNow: a freshly filled node is not re-evaluated for sale for one
// regular period (1 s; in StepDriven mode counted in steps, so the first
// regular pass at least `every` ticks after the fill evaluates it).
func (e *EA) protectedNow(hn HeldNode) bool {
	if e.opts.StepDriven {
		return e.steps.Load() < hn.protectStep
	}
	return time.Now().Before(hn.protectUntil)
}

func (e *EA) processGrow(ctx context.Context) {
	items := e.growQ.popAll()
	if len(items) == 0 {
		return
	}
	log.Printf("[EA processGrow] app=%s items=%d", e.opts.AppName, len(items))
	deadline := time.Now().Add(-e.opts.ReqTimeout)
	for _, it := range items {
		tracer := Tracer
		if tracer == nil {
			tracer = trace.NewNoopTracerProvider().Tracer("ea")
		}
		rctx, span := tracer.Start(ctx, "process_grow",
			trace.WithAttributes(
				attribute.String("instrument", it.node.NodeType),
				attribute.String("locality", it.node.Locality),
				attribute.String("relTo", it.node.RelTo),
				attribute.String("arrivedAt", it.arrivedAt.Format(time.RFC3339Nano)),
			),
		)
		if it.arrivedAt.Before(deadline) {
			log.Printf("[EA processGrow] expired node=%s", it.node.NodeType)
			span.AddEvent("expired")
			span.End()
			continue
		}
		log.Printf("[EA processGrow] node=%s locality=%s relto=%s", it.node.NodeType, it.node.Locality, it.node.RelTo)
		var linfo *LocalityInfo
		if it.node.Locality != "" {
			linfo = &LocalityInfo{Locality: it.node.Locality, RelativeTo: it.node.RelTo}
		}
		book, err := e.fetchBook(rctx, it.node.NodeType, orderBookLookupInfo(it.node.NodeType, linfo))
		bookOK := err == nil
		if err != nil {
			log.Printf("[EA processGrow] fetchBook error for %s: %v", it.node.NodeType, err)
		}
		price := e.calcPrice(it.node, book, "GROW")
		decisionID := e.decision(rctx, it.node, book, "GROW", price)
		log.Printf("[EA processGrow] computed price node=%s price=%.3f bestBid=%.3f bestAsk=%.3f", it.node.NodeType, price, book.BestBid, book.BestAsk)
		// exact price levels in the lfc market (no posted price); a book
		// that could not be read keeps the raw price
		err = e.submitBuy(rctx, it.node, price, bookOK && book.Posted == 0, decisionID)
		if err != nil {
			log.Println(err)
		}
		span.End()
	}
}

func (e *EA) processShrink(ctx context.Context) {
	// Settle sells left uncertain by an earlier failure before selling again.
	e.sweepSells(ctx)
	e.sellMu.Lock()
	retry := e.sellRetry
	e.sellRetry = nil
	e.sellMu.Unlock()
	items := append(retry, e.shrkQ.popAll()...)
	if len(items) == 0 {
		return
	}
	deadline := time.Now().Add(-e.opts.ReqTimeout)
	for _, it := range items {
		tracer := Tracer
		if tracer == nil {
			tracer = trace.NewNoopTracerProvider().Tracer("ea")
		}
		rctx, span := tracer.Start(ctx, "process_shrink",
			trace.WithAttributes(
				attribute.String("instrument", it.node.NodeType),
				attribute.String("arrivedAt", it.arrivedAt.Format(time.RFC3339Nano)),
			),
		)
		if it.arrivedAt.Before(deadline) {
			span.AddEvent("expired")
			span.End()
			continue
		}
		e.holdMu.RLock()
		hn, ok := e.Holdings[it.node.NodeType]
		e.holdMu.RUnlock()
		if !ok {
			log.Printf("[EA processShrink] skipping %s: no longer in holdings", it.node.NodeType)
			span.AddEvent("not_in_holdings")
			span.End()
			continue
		}
		if e.sellWaiting(it.node.NodeType) {
			// an earlier sell of this node may still be executed
			e.sellMu.Lock()
			e.sellRetry = append(e.sellRetry, it)
			e.sellMu.Unlock()
			span.AddEvent("sell_outcome_pending")
			span.End()
			continue
		}
		shrkInProg := hn.shrkInProg
		fmt.Printf("processing shrink for %s whos sip is :%v\n", it.node.NodeType, shrkInProg)
		if shrkInProg {
			span.AddEvent("shrink_in_progress")
			span.End()
			continue
		}
		e.holdMu.Lock()
		if _, ok := e.Holdings[it.node.NodeType]; ok {
			e.Holdings[it.node.NodeType] = HeldNode{
				ob:           hn.ob,
				shrkInProg:   true,
				protectUntil: hn.protectUntil,
				protectStep:  hn.protectStep,
			}
		} else {
			e.holdMu.Unlock()
			log.Printf("[EA processShrink] skipping %s: removed before mark", it.node.NodeType)
			span.AddEvent("removed_before_mark")
			span.End()
			continue
		}
		e.holdMu.Unlock()
		e.logHoldingsSnapshot("process_shrink_marked")
		err := e.submitSell(rctx, it.node)
		if err != nil {
			// Not lost: unmarked, and submitted again at the next pass if
			// the node is still held (it keeps its arrival time, so it
			// expires like any queued request).
			e.sellFailed(rctx, it.node.NodeType, err)
			e.sellMu.Lock()
			e.sellRetry = append(e.sellRetry, it)
			e.sellMu.Unlock()
			span.AddEvent("sell_failed_retry")
		}
		span.End()
	}
}

func (e *EA) repriceOpenOrders(ctx context.Context) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	ctx, span := tracer.Start(ctx, "reprice_open_orders")
	defer span.End()

	orders, err := e.listOrders(ctx)
	if err != nil {
		log.Printf("[ERR] In repriceOpenOrders(): %s", err)
		return
	}
	e.orderMu.Lock()
	e.openOrders = orders
	e.orderMu.Unlock()
	for _, o := range e.repriceOrder(orders) {
		e.orderMu.RLock()
		deets := e.orderDetail[o]
		e.orderMu.RUnlock()
		rctx, rspan := tracer.Start(ctx, "reprice_order",
			trace.WithAttributes(
				attribute.String("instrument", deets.Instrument),
				attribute.String("locality", deets.Locality),
				attribute.String("relative_to", deets.RelativeTo),
				attribute.String("side", deets.Side),
				attribute.String("type", deets.Type),
			),
		)
		if deets.Side == "BUY" && deets.Type == "LIMIT" {
			var node NodeSpec
			var linfo *LocalityInfo
			if deets.Locality != "" {
				node = NodeSpec{NodeType: strings.SplitN(deets.Instrument, "_", 2)[0], Locality: deets.Locality, RelTo: deets.RelativeTo}
				linfo = &LocalityInfo{Locality: deets.Locality, RelativeTo: deets.RelativeTo}
			} else {
				node = NodeSpec{NodeType: deets.Instrument, Locality: "", RelTo: ""}
				linfo = nil
			}
			book, err := e.fetchBook(rctx, node.NodeType, orderBookLookupInfo(node.NodeType, linfo))
			if err != nil {
				log.Printf("[ERR] In fetchBook in repriceOpenOrders(): %s for %s", err, node.NodeType)
				rspan.AddEvent("err_in_fetchbook")
				rspan.End()
				continue
			}
			newPrice := e.calcPrice(node, book, "GROW")
			if !math.IsNaN(newPrice) && !approxEqual(newPrice, deets.Price) {
				log.Printf("[TRACE] oldPrice: %f newPrice: %f, node: %s", deets.Price, newPrice, node)
				// The fill notification removes the order from openOrders; an
				// order that filled since listOrders is not repriced (the
				// market would refuse it anyway).
				e.orderMu.RLock()
				_, open := e.openOrders[o]
				e.orderMu.RUnlock()
				if !open {
					rspan.AddEvent("filled_before_reprice")
					rspan.End()
					continue
				}
				decisionID := e.decision(rctx, node, book, "REPRICE", newPrice)
				if err := e.replaceOrderWithBuy(rctx, o, node, newPrice, book.Posted == 0); err == nil {
					e.ledger(rctx, "order_replaced", map[string]any{"decision_id": decisionID, "order_id": o, "instrument": node.NodeType, "price": newPrice})
				}
			} else {
				rspan.AddEvent(fmt.Sprintf("price_approx_equal: %f", newPrice))
			}
		}
		rspan.End()
	}
}

// repriceOrder lists open orders in a fixed order (instrument, locality,
// relative-to, then id) instead of Go's random map order: with FCFS queues
// and posted prices the order in which a tenant's orders reach the market
// decides which of them is served.
func (e *EA) repriceOrder(orders map[string]struct{}) []string {
	ids := make([]string, 0, len(orders))
	e.orderMu.RLock()
	det := make(map[string]OrderInfo, len(orders))
	for o := range orders {
		ids = append(ids, o)
		det[o] = e.orderDetail[o]
	}
	e.orderMu.RUnlock()
	sort.Slice(ids, func(i, j int) bool {
		a, b := det[ids[i]], det[ids[j]]
		if a.Instrument != b.Instrument {
			return a.Instrument < b.Instrument
		}
		if a.Locality != b.Locality {
			return a.Locality < b.Locality
		}
		if a.RelativeTo != b.RelativeTo {
			return a.RelativeTo < b.RelativeTo
		}
		return ids[i] < ids[j]
	})
	return ids
}

func (e *EA) updatePrices(ctx context.Context) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	ctx, span := tracer.Start(ctx, "update_prices")
	defer span.End()
	e.sweepSells(ctx)

	e.holdMu.RLock()
	keys := make([]string, 0, len(e.Holdings))
	for node := range e.Holdings {
		keys = append(keys, node)
	}
	e.holdMu.RUnlock()
	// Fixed order: selling one node changes the value of the next, and Go's
	// map order is random per run.
	sort.Strings(keys)

	for _, node := range keys {
		e.holdMu.RLock()
		hn, ok := e.Holdings[node]
		e.holdMu.RUnlock()

		rctx, rspan := tracer.Start(ctx, "update_price",
			trace.WithAttributes(
				attribute.String("instrument", node),
			),
		)

		if !ok || hn.shrkInProg {
			rspan.AddEvent("shrink_in_progress")
			rspan.End()
			continue
		}
		if e.sellWaiting(node) {
			rspan.AddEvent("sell_outcome_pending")
			rspan.End()
			continue
		}
		if e.protectedNow(hn) {
			rspan.AddEvent("post_grow_protected")
			rspan.End()
			continue
		}

		// Best bid by OTHERS: own standing bids for more nodes of this type are
		// netted out (they are not rent, and must not trigger a self-sale).
		newbook, err := e.fetchBookExcludingOwn(rctx, node)
		if err != nil {
			log.Printf("[ERR] In fetchBook in updatePrices(): %s for %s", err, node)
			rspan.AddEvent("err_in_fetchbook")
			rspan.End()
			continue
		}
		price := e.calcPrice(NodeSpec{NodeType: node, Locality: "", RelTo: ""}, newbook, "SHRINK")
		_ = e.decision(rctx, NodeSpec{NodeType: node, Locality: "", RelTo: ""}, newbook, "SHRINK", price)
		log.Printf("[DEBUG] Considering %f (price) vs %.3f (newbook.Rent; bestBid %.3f, bestAsk %.3f) for %s", price, newbook.Rent, newbook.BestBid, newbook.BestAsk, node)

		// Sell when the node is worth less to the tenant than holding it costs:
		// the rent (LaissezCloud: the best bid by others; FCFS: the posted
		// price).
		if price < newbook.Rent && !approxEqual(newbook.Rent, price) {
			e.holdMu.Lock()
			if _, ok := e.Holdings[node]; ok {
				e.Holdings[node] = HeldNode{
					ob:           newbook,
					shrkInProg:   true,
					protectUntil: hn.protectUntil,
					protectStep:  hn.protectStep,
				}
			}
			e.holdMu.Unlock()
			e.logHoldingsSnapshot("auto_shrink_marked")
			if newbook.Posted > 0 {
				// posted price (FCFS, FCFS-P): giving the node back is a
				// release at the posted price
				err = e.submitSell(rctx, NodeSpec{NodeType: node, Locality: "", RelTo: ""})
			} else {
				var sold bool
				sold, err = e.sellAtAsk(rctx, node, price)
				if !sold && err == nil {
					e.holdMu.Lock()
					if h, ok := e.Holdings[node]; ok {
						h.shrkInProg = false // kept: judged again at the next pass
						e.Holdings[node] = h
					}
					e.holdMu.Unlock()
				}
			}
			if err != nil {
				// Unmarked, so the sale is judged again at the next pass
				// (the auto-sell's retry) if the node is still held.
				e.sellFailed(rctx, node, err)
			}
		} else {
			e.holdMu.Lock()
			if _, ok := e.Holdings[node]; ok {
				e.Holdings[node] = HeldNode{
					ob:           newbook,
					shrkInProg:   false,
					protectUntil: hn.protectUntil,
					protectStep:  hn.protectStep,
				}
			}
			e.holdMu.Unlock()
		}
		rspan.End()
	}
}

func (e *EA) ClearOpenOrders() {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	ctx, span := tracer.Start(context.Background(), "clear_open_orders")
	defer span.End()
	orders, err := e.listOrders(ctx)
	if err != nil {
		log.Printf("[ERR] In clearingOpenOrders(): %s", err)
		return
	}
	for o := range orders {
		e.orderMu.RLock()
		info := e.orderDetail[o]
		e.orderMu.RUnlock()
		rctx, rspan := tracer.Start(context.Background(), "clear_open_order",
			trace.WithAttributes(
				attribute.String("instrument", info.Instrument),
				attribute.Float64("old_price", info.Price),
			),
		)
		log.Printf("[TRACE] Cancelling oldPrice: %f, node: %s, pubid: %s", info.Price, info.Instrument, o)
		e.cancelOrder(rctx, o)
		rspan.End()
	}
}
