package ea

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// errOrderGone: the market refused a request about an order that is no longer
// resting (HTTP 409), e.g. a REPLACE of an order that has just filled.
var errOrderGone = errors.New("order no longer resting")

func (e *EA) replaceOrderWithBuy(ctx context.Context, pubID string, n NodeSpec, price float64, exact bool) error {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "replace_order_with_buy")
	defer span.End()
	log.Printf("[DEBUG] Replacing %s with Buy for %s locality: %s, relto: %s, at price %f", pubID, n.NodeType, n.Locality, n.RelTo, price)
	wire, ticks := marketPrice(price, exact)
	payload := []map[string]any{
		{
			"instrument":  n.NodeType,
			"locality":    n.Locality,
			"relTo":       n.RelTo,
			"side":        "BUY",
			"type":        "LIMIT",
			"timeinforce": "GTC",
			"amount":      1,
			"price":       wire,
		},
	}
	oids, err := e.postJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubID), payload)
	if errors.Is(err, errOrderGone) {
		// The order filled (or was withdrawn) before the reprice reached the
		// market, which refused the replace and created nothing. Drop it from
		// the open list and do not retry; its orderDetail entry stays, as for
		// any filled order (the fill notification reads its scope).
		log.Printf("[EA] replace of %s refused: no longer resting", pubID)
		e.orderMu.Lock()
		delete(e.openOrders, pubID)
		e.orderMu.Unlock()
		e.ledger(ctx, "order_replace_refused", map[string]any{"order_id": pubID, "instrument": n.NodeType, "price": price})
		return err
	}
	if err != nil {
		fmt.Printf("post to trade-orders in replace with buy: %s\n", err)
		return err
	}
	if len(oids) == 0 {
		panic("no oids")
	}
	if kept := e.dropRefused(ctx, oids, n, price); len(kept) < len(oids) {
		// the market withdrew the waiting request instead of repricing it
		e.orderMu.Lock()
		delete(e.orderDetail, pubID)
		delete(e.openOrders, pubID)
		e.orderMu.Unlock()
		oids = kept
	}
	e.orderMu.Lock()
	for _, oid := range oids {
		e.orderDetail[oid] = OrderInfo{
			Side:       "BUY",
			Type:       "LIMIT",
			Price:      price,
			Ticks:      ticks,
			Locality:   n.Locality,
			RelativeTo: n.RelTo,
			Instrument: n.NodeType,
		}
	}
	e.orderMu.Unlock()
	return err
}

// dropRefused removes refusals from a market's order-id answer and tells the
// tenant about each one with a grow.rejected event, so a refused request is
// neither recorded as an open order nor left counted as pending by the tenant.
func (e *EA) dropRefused(ctx context.Context, oids []string, n NodeSpec, price float64) []string {
	kept := oids[:0:0]
	for _, oid := range oids {
		if oid != refusedOrderID {
			kept = append(kept, oid)
			continue
		}
		log.Printf("[EA] market refused BUY %s locality=%s at %.3f", n.NodeType, n.Locality, price)
		e.ledger(ctx, "order_refused", map[string]any{"instrument": n.NodeType, "price": price, "locality": n.Locality, "rel_to": n.RelTo})
		e.emitRejectedEvent(n, price)
	}
	return kept
}

// marketScale: the lfc market stores prices as fixed-point thousandths and
// converts a float by truncation (fpdecimal.FromFloat: int64(p*1000)), so
// 1.0059 rests at 1.005 and even 1.005 at 1.004 (1.005*1000 is
// 1004.999...). The EA keys its own bids by the stored level so that they
// are netted out of the depth.
const marketScale = 1000

// marketPrice returns the price to send for a LIMIT order and the level, in
// thousandths, at which the market stores it. With exact (the lfc market) it
// sends the middle of the level, (k+0.5)/1000, which every conversion that
// truncates or rounds to thousandths stores as k, and k is chosen as the
// level of p (floor, so a price on a level stays on it). Without exact (FCFS
// markets: the limit is compared as a float with the posted price) the raw
// price is sent unchanged, and ticks is the market's own conversion.
func marketPrice(p float64, exact bool) (wire float64, ticks int64) {
	if math.IsNaN(p) || math.IsInf(p, 0) {
		return p, 0
	}
	if !exact {
		return p, int64(p * marketScale)
	}
	k := int64(math.Floor(p*marketScale + 1e-6))
	return (float64(k) + 0.5) / marketScale, k
}

// depthTicks reads a depth price level ("1.005") as thousandths.
func depthTicks(level float64) int64 { return int64(math.Round(level * marketScale)) }

func (e *EA) submitBuy(ctx context.Context, n NodeSpec, price float64, exact bool, decisionIDs ...string) error {
	decisionID := ""
	if len(decisionIDs) > 0 { decisionID = decisionIDs[0] }
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "submit_buy")
	defer span.End()
	log.Printf("[TRACE] Submitting Buy for %s locality: %s, relto: %s, at price %f", n.NodeType, n.Locality, n.RelTo, price)
	wire, ticks := marketPrice(price, exact)
	payload := []map[string]any{
		{
			"instrument":  n.NodeType,
			"locality":    n.Locality,
			"relTo":       n.RelTo,
			"side":        "BUY",
			"type":        "LIMIT",
			"timeinforce": "GTC",
			"amount":      1,
			"price":       wire,
		},
	}
	oids, err := e.postJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID), payload)
	if err != nil {
		fmt.Printf("post to trade-orders in submit buy: %s\n", err)
		return err
	}
	if len(oids) == 0 {
		panic("no oids")
	}
	oids = e.dropRefused(ctx, oids, n, price)
	for _, oid := range oids { e.ledger(ctx, "order_submitted", map[string]any{"decision_id": decisionID, "order_id": oid, "instrument": n.NodeType, "side":"BUY", "price":price, "locality":n.Locality, "rel_to":n.RelTo}) }
	e.orderMu.Lock()
	for _, oid := range oids {
		e.orderDetail[oid] = OrderInfo{
			Side:       "BUY",
			Type:       "LIMIT",
			Price:      price,
			Ticks:      ticks,
			Locality:   n.Locality,
			RelativeTo: n.RelTo,
			Instrument: n.NodeType,
		}
	}
	e.orderMu.Unlock()
	return err
}

func (e *EA) submitSell(ctx context.Context, n NodeSpec) error {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "submit_sell")
	defer span.End()
	log.Printf("[DEBUG] Submitting MARKET SELL for %s", n.NodeType)
	payload := []map[string]any{
		{
			"instrument":  n.NodeType,
			"side":        "SELL",
			"type":        "MARKET",
			"timeinforce": "GTC",
			"amount":      1,
			"price":       0,
		},
	}
	_, err := e.postJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID), payload)
	return err
}

// sellAtAsk is the auto-sell in LaissezCloud: a LIMIT sell at the tenant's
// ask, kept only if it fills at once. The EA decides to sell because a bid by
// others (the rent) exceeds what the node is worth to the tenant (the ask).
// Several holders may answer the same bid in the same step; a LIMIT sell at
// the ask fills only against
// a bid at or above it (at the bid's price); if none is left it rests, and is
// withdrawn here, so the node is kept and judged again at the next pass. The
// market answers the POST after matching, so an order still open is unfilled.
// Returns whether the order is gone (filled).
func (e *EA) sellAtAsk(ctx context.Context, node string, ask float64) (bool, error) {
	log.Printf("[DEBUG] Submitting LIMIT SELL for %s at ask %.3f", node, ask)
	askWire, _ := marketPrice(ask, true) // lfc only (FCFS releases at the posted price)
	oids, err := e.postJSON(ctx, fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID), []map[string]any{{
		"instrument":  node,
		"side":        "SELL",
		"type":        "LIMIT",
		"timeinforce": "GTC",
		"amount":      1,
		"price":       askWire,
	}})
	if err != nil {
		return false, err
	}
	if len(oids) == 0 {
		return false, fmt.Errorf("sell %s: %w: market returned no order id", node, errMarketRefused)
	}
	id := oids[0]
	// Until it is known to be filled or withdrawn the order may rest:
	// tracked, so sweepSells withdraws it if a step below fails.
	e.sellMu.Lock()
	if e.sellOpen == nil {
		e.sellOpen = map[string]string{}
	}
	e.sellOpen[id] = node
	e.sellMu.Unlock()
	open, err := e.listOrders(ctx)
	if err != nil {
		// Filled or resting, unknown: withdraw it all the same. The DELETE
		// is harmless for a filled order (the market answers 200).
		if cerr := e.cancelOrder(ctx, id); cerr == nil {
			e.settleSell(id)
		}
		return false, fmt.Errorf("%w: %v", errSellTracked, err)
	}
	if _, resting := open[id]; !resting {
		e.settleSell(id)
		return true, nil
	}
	if err := e.cancelOrder(ctx, id); err != nil {
		return false, fmt.Errorf("%w: %v", errSellTracked, err) // withdrawn at the next pass
	}
	e.settleSell(id)
	e.holdMu.RLock()
	_, held := e.Holdings[node]
	e.holdMu.RUnlock()
	if !held {
		// filled between the listing and the withdrawal
		log.Printf("[EA auto-sell] %s sold at or above ask %.3f before the withdrawal", node, ask)
		return true, nil
	}
	log.Printf("[EA auto-sell] no bid at or above ask %.3f for %s any more: withdrawn, kept", ask, node)
	return false, nil
}

func (e *EA) settleSell(oid string) {
	e.sellMu.Lock()
	delete(e.sellOpen, oid)
	e.sellMu.Unlock()
}

// errMarketRefused marks an answer by which the market refused a request
// (HTTP 4xx): nothing was queued or executed.
var errMarketRefused = errors.New("refused by the market")

// errSellTracked marks a failure after the market accepted a sell and gave
// its id: the order is tracked in sellOpen until it is known to be gone, so
// its outcome is not in doubt.
var errSellTracked = errors.New("sell order tracked")

// errNoAnswer marks a request that got no HTTP answer (timeout, connection
// error): the market may still have it queued.
var errNoAnswer = errors.New("no answer from the market")

// sellUnsureFor: after a sell POST that got no answer, for this long the node
// is not offered again (the request may still be queued at the market, which
// does not check who holds a node) and open orders the EA has no record of
// are withdrawn. 50 ticks at 100 ms; the client has already waited its 15 s
// timeout. A 5xx is an answer: the node is judged again at the next pass,
// and only the withdrawal of unrecorded orders is kept for the window (the
// market may have stored a LIMIT sell before failing).
const sellUnsureFor = 5 * time.Second

// sellFailed handles a sell (tenant shrink or auto-sell) that returned an
// error. The node is unmarked, so it is not left in shrink-in-progress for
// good; a node the market did sell is removed by its shrink-success
// notification, which every retry checks first. Any SELL of ours that may
// still rest is withdrawn, now and at each later pass until the market
// answers, so none stays in the book unnoticed. Unless the market refused the
// sell (4xx) or gave its id, open orders without a record are withdrawn for
// sellUnsureFor; when it gave no answer at all, the node is not offered
// again in that window either.
func (e *EA) sellFailed(ctx context.Context, node string, err error) {
	sweep := !errors.Is(err, errMarketRefused) && !errors.Is(err, errSellTracked)
	unsure := errors.Is(err, errNoAnswer)
	log.Printf("[EA sell] %s: %v; node unmarked, resting sells withdrawn (no answer: %v)", node, err, unsure)
	e.holdMu.Lock()
	if h, ok := e.Holdings[node]; ok {
		h.shrkInProg = false
		e.Holdings[node] = h
	}
	e.holdMu.Unlock()
	until := time.Now().Add(sellUnsureFor)
	e.sellMu.Lock()
	if sweep {
		e.sellUnsureUntil = until
	}
	if unsure {
		if e.sellWait == nil {
			e.sellWait = map[string]time.Time{}
		}
		e.sellWait[node] = until
	}
	e.sellMu.Unlock()
	e.ledger(ctx, "sell_failed", map[string]any{"instrument": node, "error": err.Error(), "uncertain": unsure})
	e.sweepSells(ctx)
}

// sellWaiting: a sell of node failed with an unknown outcome a short while
// ago; do not offer it again yet.
func (e *EA) sellWaiting(node string) bool {
	e.sellMu.Lock()
	defer e.sellMu.Unlock()
	until, ok := e.sellWait[node]
	if ok && !time.Now().Before(until) {
		delete(e.sellWait, node)
		return false
	}
	return ok
}

// sweepSells withdraws this EA's SELL orders that may still rest: LIMIT
// sells not yet known to be filled or withdrawn, and, while a failed sell
// POST may still be queued at the market, any open order the EA has no
// record of (its own BUYs are all in orderDetail; a tenant never keeps a sell
// resting). Runs at the start of the shrink and price passes; costs nothing
// when everything is settled.
func (e *EA) sweepSells(ctx context.Context) {
	e.sellMu.Lock()
	unsure := time.Now().Before(e.sellUnsureUntil)
	pending := len(e.sellOpen) > 0 || unsure
	e.sellMu.Unlock()
	if !pending {
		return
	}
	open, err := e.listOrders(ctx)
	if err != nil {
		log.Printf("[EA sell] listing open orders to settle sells: %v (again at the next pass)", err)
		return
	}
	e.sellMu.Lock()
	for oid := range e.sellOpen {
		if _, resting := open[oid]; !resting {
			delete(e.sellOpen, oid)
		}
	}
	e.sellMu.Unlock()
	ids := make([]string, 0, len(open))
	for oid := range open {
		ids = append(ids, oid)
	}
	sort.Strings(ids)
	for _, oid := range ids {
		e.sellMu.Lock()
		node, isSell := e.sellOpen[oid]
		e.sellMu.Unlock()
		e.orderMu.RLock()
		_, known := e.orderDetail[oid]
		e.orderMu.RUnlock()
		if !isSell && (known || !unsure) {
			continue
		}
		if err := e.cancelOrder(ctx, oid); err != nil {
			log.Printf("[EA sell] withdrawing resting order %s (%s): %v (again at the next pass)", oid, node, err)
			continue
		}
		e.settleSell(oid)
		log.Printf("[EA sell] withdrew resting order %s (%s) left by a failed sell", oid, node)
		e.ledger(ctx, "sell_withdrawn", map[string]any{"order_id": oid, "instrument": node})
	}
}

func (e *EA) listOrders(ctx context.Context) (map[string]struct{}, error) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "list_orders")
	defer span.End()
	url := fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID)
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := e.cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	var out map[string]struct{}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// bookDepth is the market's order-book response: price level -> volume.
type bookDepth struct {
	Ask  map[string]string `json:"ask"`
	Bid  map[string]string `json:"bid"`
	Rent string            `json:"rent,omitempty"` // posted price (FCFS markets); absent in LaissezCloud
}

// refusedOrderID is what a market returns instead of an order id when it
// refuses a BUY (FCFS: limit below the posted price).
const refusedOrderID = "REFUSED"

func (e *EA) fetchDepth(ctx context.Context, instrument string, linfo *LocalityInfo) (bookDepth, error) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "fetch_book")
	defer span.End()
	reqPayload := LocalityInfo{CallerAppId: e.opts.AppName}
	if linfo != nil {
		reqPayload.Locality = linfo.Locality
		reqPayload.RelativeTo = linfo.RelativeTo
		if linfo.CallerAppId != "" {
			reqPayload.CallerAppId = linfo.CallerAppId
		}
	}
	body, err := json.Marshal(reqPayload)
	if err != nil {
		return bookDepth{}, err
	}
	url := fmt.Sprintf("http://%s/order-books/%s", e.opts.ServerName, instrument)

	req, err := http.NewRequestWithContext(rctx, http.MethodGet, url, bytes.NewBuffer(body))
	if err != nil {
		return bookDepth{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := e.cli.Do(req)
	if err != nil {
		return bookDepth{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		return bookDepth{}, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	var ob bookDepth
	if err := json.NewDecoder(resp.Body).Decode(&ob); err != nil {
		return bookDepth{}, err
	}
	return ob, nil
}

// reduceDepth finds the lowest ask and the highest bid; ownBids (price key ->
// count of this EA's own resting buy orders at that level) is netted out of
// the bid side first.
func reduceDepth(ob bookDepth, ownBids map[int64]float64) (OrderBook, error) {
	var out OrderBook
	if len(ob.Ask) > 0 {
		bestAsk := math.MaxFloat64
		for k := range ob.Ask {
			price, err := strconv.ParseFloat(k, 64)
			if err != nil {
				return out, fmt.Errorf("bad ask key %q: %w", k, err)
			}
			if price < bestAsk {
				bestAsk = price
			}
		}
		out.BestAsk = bestAsk
	}
	if len(ob.Bid) > 0 {
		bestBid := -math.MaxFloat64
		for k, v := range ob.Bid {
			price, err := strconv.ParseFloat(k, 64)
			if err != nil {
				return out, fmt.Errorf("bad bid key %q: %w", k, err)
			}
			qty, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return out, fmt.Errorf("bad bid volume %q: %w", v, err)
			}
			if qty -= ownBids[depthTicks(price)]; qty <= 1e-9 {
				continue
			}
			if price > bestBid {
				bestBid = price
			}
		}
		if bestBid > -math.MaxFloat64 {
			out.BestBid = bestBid
		}
	}
	out.Rent = out.BestBid
	if ob.Rent != "" {
		rent, err := strconv.ParseFloat(ob.Rent, 64)
		if err != nil {
			return out, fmt.Errorf("bad rent %q: %w", ob.Rent, err)
		}
		out.Rent = rent
		out.Posted = rent
	}
	return out, nil
}

// ParseBook decodes an order book as the exchange returns it -- price-level
// depth {"ask": {price: volume}, "bid": {...}, "rent": posted} -- into best
// prices, the same reduction the EA itself uses (no own-bid netting). A body
// already in the reduced form (BestBidPrice/BestAskPrice) is accepted as is.
// Tenants that fetch books through the exchange passthrough must use this:
// unmarshalling depth straight into OrderBook silently yields {0 0}.
func ParseBook(body []byte) (OrderBook, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(body, &probe); err != nil {
		return OrderBook{}, err
	}
	_, hasAsk := probe["ask"]
	_, hasBid := probe["bid"]
	if !hasAsk && !hasBid {
		var ob OrderBook
		err := json.Unmarshal(body, &ob)
		return ob, err
	}
	var d bookDepth
	if err := json.Unmarshal(body, &d); err != nil {
		return OrderBook{}, err
	}
	return reduceDepth(d, nil)
}

func (e *EA) fetchBook(ctx context.Context, instrument string, linfo *LocalityInfo) (OrderBook, error) {
	ob, err := e.fetchDepth(ctx, instrument, linfo)
	if err != nil {
		return OrderBook{}, err
	}
	return reduceDepth(ob, nil)
}

// fetchBookExcludingOwn is fetchBook for a node this EA holds. The rent the
// market charges and the auto-shrink test both use the best OUTSTANDING bid on
// the node, which (paper) means bids by OTHERS. The exchange appends every
// type-level limit bid to each node book of that type, so this EA's own
// standing bids for MORE nodes of the same type would otherwise count as rent
// on the nodes it already holds. Own open BUY orders of the node's type are netted out
// of the depth, price level by price level.
func (e *EA) fetchBookExcludingOwn(ctx context.Context, node string) (OrderBook, error) {
	ob, err := e.fetchDepth(ctx, node, nil)
	if err != nil {
		return OrderBook{}, err
	}
	nodeType := strings.SplitN(node, "_", 2)[0]
	own := map[int64]float64{}
	e.orderMu.RLock()
	for oid, d := range e.orderDetail {
		if _, open := e.openOrders[oid]; !open {
			continue
		}
		if d.Side != "BUY" || d.Type != "LIMIT" || strings.SplitN(d.Instrument, "_", 2)[0] != nodeType {
			continue
		}
		own[d.Ticks] += 1 // the level the market stores the bid at
	}
	e.orderMu.RUnlock()
	return reduceDepth(ob, own)
}

func (e *EA) cancelOrder(ctx context.Context, pubID string) error {
	url := fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubID)
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	resp, err := e.cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("DELETE %s: %s", url, resp.Status)
	}
	return nil
}

func (e *EA) postJSON(ctx context.Context, url string, payload any) ([]string, error) {
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.cli.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errNoAnswer, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("%w: POST %s: %s", errOrderGone, url, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode/100 == 4 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("%w: POST %s: %s: %s", errMarketRefused, url, resp.Status, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("POST %s: %s: %s", url, resp.Status, strings.TrimSpace(string(body)))
	}
	var out []string
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("url: %s payload: %s got: %s, post decode: %w", url, payload, resp.Body, err)
	}
	return out, nil
}
