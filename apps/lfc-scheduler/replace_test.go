package main

import (
	"errors"
	"testing"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
)

func bid(id string, price float64) *mtg.Order {
	return mtg.NewLimitOrder(id, mtg.Buy, mtg.FromFloat(1), mtg.FromFloat(price), mtg.GTC, "")
}

func setupAccount(t *testing.T) *mtg.OrderBook {
	t.Helper()
	shr.Climu.Lock()
	shr.Clients["acc"] = &shr.TradingAccount{AppId: "tenant", Orders: map[string]struct{}{}}
	shr.Climu.Unlock()
	return mtg.NewOrderBook("H100", nil)
}

// A reprice of a resting order is unchanged: the old price goes, the new one rests.
func TestReplaceRestingOrder(t *testing.T) {
	ob := setupAccount(t)
	if err := new_order_logic(shr.Job{OrderID: "o1", TradingAccID: "acc", Book: ob, Body: bid("o1", 0.6)}); err != nil {
		t.Fatal(err)
	}
	if err := replace_logic(shr.Job{OrderID: "o1", TradingAccID: "acc", Book: ob, Body: bid("o1", 0.7)}); err != nil {
		t.Fatalf("replace of a resting order: %v", err)
	}
	if got := ob.GetBestBid(); got != 0.7 {
		t.Fatalf("best bid after replace: want 0.7, got %v", got)
	}
	if ob.GetOrder("o1") == nil {
		t.Fatal("replaced order not resting")
	}
}

// A REPLACE that arrives after the order filled
// is refused and creates no new order.
func TestReplaceAfterFillIsRefused(t *testing.T) {
	ob := setupAccount(t)
	if err := new_order_logic(shr.Job{OrderID: "o2", TradingAccID: "acc", Book: ob, Body: bid("o2", 0.6)}); err != nil {
		t.Fatal(err)
	}
	// the order fills (a seller takes it), as in the matching engine
	if _, err := ob.Process(mtg.NewLimitOrder("s1", mtg.Sell, mtg.FromFloat(1), mtg.FromFloat(0.5), mtg.GTC, "")); err != nil {
		t.Fatal(err)
	}
	if ob.GetOrder("o2") != nil {
		t.Fatal("setup: order still resting after the fill")
	}
	err := replace_logic(shr.Job{OrderID: "o2", TradingAccID: "acc", Book: ob, Body: bid("o2", 0.7)})
	if !errors.Is(err, shr.ErrNotResting) {
		t.Fatalf("replace after fill: want ErrNotResting, got %v", err)
	}
	if ob.GetOrder("o2") != nil || ob.GetBestBid() != 0 {
		t.Fatalf("replace after fill created a live order (best bid %v)", ob.GetBestBid())
	}
	// an unknown id is refused the same way
	if err := replace_logic(shr.Job{OrderID: "nope", TradingAccID: "acc", Book: ob, Body: bid("nope", 0.7)}); !errors.Is(err, shr.ErrNotResting) {
		t.Fatalf("replace of unknown order: %v", err)
	}
}
