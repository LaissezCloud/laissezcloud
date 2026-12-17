package main

import (
	"context"
	"testing"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
	"go.opentelemetry.io/otel/trace/noop"
)

func lim(id string, side mtg.Side, p float64) *mtg.Order {
	return mtg.NewLimitOrder(id, side, mtg.FromFloat(1), mtg.FromFloat(p), mtg.GTC, "")
}

// node book N under type book T; accounts MASTER, holder, b.
func world(t *testing.T) (typ, node *mtg.OrderBook) {
	t.Helper()
	rootTracer = noop.NewTracerProvider().Tracer("t")
	is_scalability_test = true // skip the HTTP notifications
	shr.OrderRootBook = map[string]*shr.RootInfo{}
	shr.NodeMap = map[string]shr.Node{"H100_0001": {Name: "H100_0001", Type: "H100", Busy: true}}
	shr.Climu.Lock()
	shr.Clients["MASTER"] = &shr.TradingAccount{AppId: "cloud_madcim", Orders: map[string]struct{}{}}
	shr.Clients["holder"] = &shr.TradingAccount{AppId: "holder", Orders: map[string]struct{}{}}
	shr.Clients["b"] = &shr.TradingAccount{AppId: "b", Orders: map[string]struct{}{}}
	shr.Climu.Unlock()
	typ = mtg.NewOrderBook("H100", nil)
	node = mtg.NewOrderBook("H100_0001", typ)
	return
}

func submit(t *testing.T, acc, id string, ob *mtg.OrderBook, o *mtg.Order) error {
	t.Helper()
	return new_order_logic(shr.Job{CTX: context.Background(), OrderID: id, TradingAccID: acc, Book: ob, Body: o})
}

// LIMIT sell at the ask: no bid >= ask -> rests (on the node and type book);
// cancel restores the book; a bid >= ask fills at the bid's price.
func TestReviewLimitSellAtAsk(t *testing.T) {
	typ, node := world(t)
	_ = submit(t, "MASTER", "M", node, lim("M", mtg.Buy, 0.5)) // floor bid
	if err := submit(t, "holder", "S1", node, lim("S1", mtg.Sell, 0.69)); err != nil {
		t.Fatal(err)
	}
	if _, open := shr.Clients["holder"].Orders["S1"]; !open || node.GetOrder("S1") == nil {
		t.Fatal("unfilled LIMIT sell should rest and be listed")
	}
	if typ.GetBestAsk() != 0.69 {
		t.Fatalf("resting ask visible in type book: got %v", typ.GetBestAsk())
	}
	if err := cancel_logic(shr.Job{CTX: context.Background(), OrderID: "S1", TradingAccID: "holder"}); err != nil {
		t.Fatal(err)
	}
	if typ.GetBestAsk() != 0 || node.GetBestBid() != 0.5 || node.GetOrder("M") == nil {
		t.Fatalf("book not restored: ask %v bid %v", typ.GetBestAsk(), node.GetBestBid())
	}
	// a type-level bid of 2.669 by b; the sell at 0.69 fills at 2.669
	_ = submit(t, "b", "B1", typ, lim("B1", mtg.Buy, 2.669))
	if err := submit(t, "holder", "S2", node, lim("S2", mtg.Sell, 0.69)); err != nil {
		t.Fatal(err)
	}
	if node.GetOrder("S2") != nil || node.GetOrder("B1") != nil || typ.GetOrder("B1") != nil || node.GetOrder("M") == nil {
		t.Fatal("S2 should fill against B1 only")
	}
	// cancelling an order that has just filled: answers OK, changes nothing
	if err := cancel_logic(shr.Job{CTX: context.Background(), OrderID: "S2", TradingAccID: "holder"}); err != nil {
		t.Fatalf("cancel after fill: %v", err)
	}
	if node.GetBestBid() != 0.5 {
		t.Fatal("cancel after fill disturbed the book")
	}
}

// A bid arriving while the ask rests fills at the ASK (maker price), not the bid.
func TestReviewBidDuringRestFillsAtAsk(t *testing.T) {
	typ, node := world(t)
	_ = submit(t, "MASTER", "M", node, lim("M", mtg.Buy, 0.5))
	_ = submit(t, "holder", "S", node, lim("S", mtg.Sell, 0.69))
	done, err := typ.Process(lim("B", mtg.Buy, 2.669))
	if err != nil || len(done.Trades) != 2 || done.Trades[1].Price.Float64() != 0.69 {
		t.Fatalf("bid during rest: %v %v", done, err)
	}
}

// Power steering: MASTER raises its bid on a held node by MREPLACE while the
// holder's ask rests: MASTER buys the node at the ask (maker price).
func TestReviewMReplaceHitsRestingAsk(t *testing.T) {
	_, node := world(t)
	_ = submit(t, "MASTER", "M", node, lim("M", mtg.Buy, 0.5))
	_ = submit(t, "holder", "S", node, lim("S", mtg.Sell, 0.69))
	job := shr.Job{CTX: context.Background(), OrderID: "M", TradingAccID: "MASTER", Book: node, Body: lim("M", mtg.Buy, 1.2)}
	_ = cancel_logic(job)
	if err := new_order_logic(job); err != nil {
		t.Fatalf("mreplace: %v", err)
	}
	t.Logf("after MREPLACE: S resting=%v M side=%v askBest=%v bidBest=%v", node.GetOrder("S") != nil, shr.OrderRootBook["M"].Side, node.GetBestAsk(), node.GetBestBid())
}

// A SELL hits MASTER's bid M at P while a tenant bid at the same P stands
// behind it: the sale completes, then the operator's re-offer sells the node
// to the tied bidder; M ends as the operator's bid on the node again.
func TestReviewFix358(t *testing.T) {
	for _, sell := range []*mtg.Order{mtg.NewMarketOrder("S", mtg.Sell, mtg.FromFloat(1)), lim("S", mtg.Sell, 0.69)} {
		typ, node := world(t)
		_ = submit(t, "MASTER", "M", node, lim("M", mtg.Buy, 1.2))
		_ = submit(t, "b", "B1", typ, lim("B1", mtg.Buy, 1.2))
		if err := submit(t, "holder", "S", node, sell); err != nil {
			t.Fatalf("sell: %v", err)
		}
		_, bOpen := shr.Clients["b"].Orders["B1"]
		_, mOpen := shr.Clients["MASTER"].Orders["M"]
		r := shr.OrderRootBook["M"]
		if typ.GetOrder("B1") != nil || bOpen || node.GetOrder("M") == nil || !mOpen || r.Side != mtg.Buy || node.GetBestBid() != 1.2 || !shr.NodeMap["H100_0001"].Busy {
			t.Errorf("fix: B1 book=%v open=%v M book=%v open=%v side=%v bid=%v busy=%v", typ.GetOrder("B1") != nil, bOpen, node.GetOrder("M") != nil, mOpen, r.Side, node.GetBestBid(), shr.NodeMap["H100_0001"].Busy)
		}
	}
}

// Without a tie nothing changes: the operator's re-offer rests on the node
// at the trade price, no second sale.
func TestCounterOrderWithoutTieRests(t *testing.T) {
	typ, node := world(t)
	_ = submit(t, "MASTER", "M", node, lim("M", mtg.Buy, 1.2))
	_ = submit(t, "b", "B1", typ, lim("B1", mtg.Buy, 1.1)) // below, no tie
	if err := submit(t, "holder", "S", node, mtg.NewMarketOrder("S", mtg.Sell, mtg.FromFloat(1))); err != nil {
		t.Fatal(err)
	}
	r := shr.OrderRootBook["M"]
	_, bOpen := shr.Clients["b"].Orders["B1"]
	if r.Side != mtg.Sell || node.GetOrder("M") == nil || node.GetBestAsk() != 1.2 || typ.GetOrder("B1") == nil || !bOpen || shr.NodeMap["H100_0001"].Busy {
		t.Fatalf("no tie: M side=%v resting=%v ask=%v, B1 resting=%v open=%v, busy=%v",
			r.Side, node.GetOrder("M") != nil, node.GetBestAsk(), typ.GetOrder("B1") != nil, bOpen, shr.NodeMap["H100_0001"].Busy)
	}
}
