package ea

import (
	"context"
	"encoding/json"
	"testing"
)

// LaissezCloud books carry no rent: the rent is the best bid by others.
func TestReduceDepthRentDefaultsToBestBid(t *testing.T) {
	ob, err := reduceDepth(bookDepth{Ask: map[string]string{"0.5": "1"}, Bid: map[string]string{"2.1": "1", "1.9": "2"}}, nil)
	if err != nil || ob.BestBid != 2.1 || ob.Rent != 2.1 || ob.BestAsk != 0.5 {
		t.Fatalf("%+v %v", ob, err)
	}
}

// FCFS books report the posted price as rent and no phantom bid.
func TestReduceDepthPostedRent(t *testing.T) {
	var d bookDepth
	if err := json.Unmarshal([]byte(`{"ask":{},"bid":{},"rent":"1.430000"}`), &d); err != nil {
		t.Fatal(err)
	}
	ob, err := reduceDepth(d, nil)
	if err != nil || ob.BestBid != 0 || ob.Rent != 1.43 {
		t.Fatalf("%+v %v", ob, err)
	}
}

func TestBillingUsesRent(t *testing.T) {
	e := &EA{Holdings: map[string]HeldNode{
		"H100_0001": {ob: OrderBook{BestBid: 0, Rent: 1.43}},
		"A100_0001": {ob: OrderBook{BestBid: 0.7, Rent: 0.7}},
	}}
	if got := e.BillingSnapshot(); got < 2.1299 || got > 2.1301 {
		t.Fatalf("billing %v, want 2.13", got)
	}
}

// A refusal is not recorded as an order and is reported to the tenant.
func TestRefusalBecomesRejectedEvent(t *testing.T) {
	e := &EA{eventCh: make(chan []byte, 4), orderDetail: map[string]OrderInfo{}, openOrders: map[string]struct{}{}}
	kept := e.dropRefused(context.Background(), []string{"REFUSED", "abc"}, NodeSpec{NodeType: "A100", Locality: "Anywhere"}, 0.83)
	if len(kept) != 1 || kept[0] != "abc" {
		t.Fatalf("kept %v", kept)
	}
	var ev map[string]any
	if err := json.Unmarshal(<-e.eventCh, &ev); err != nil || ev["type"] != "grow.rejected" || ev["instrument"] != "A100" {
		t.Fatalf("event %v err %v", ev, err)
	}
}

func TestOpenBuysCountsQueueAndRestingBuys(t *testing.T) {
	e := &EA{growQ: newQueue(), orderDetail: map[string]OrderInfo{
		"o1": {Side: "BUY"}, "o2": {Side: "BUY"}, "o3": {Side: "SELL"},
	}, openOrders: map[string]struct{}{"o1": {}, "o3": {}}}
	e.growQ.push(queued{node: NodeSpec{NodeType: "H100"}})
	if n := e.OpenBuys(); n != 2 {
		t.Fatalf("OpenBuys = %d, want 2 (one queued, one resting BUY)", n)
	}
}

// The node.added event carries the scope the filled order was requested at.
func TestNodeAddedCarriesRequestedScope(t *testing.T) {
	e := &EA{eventCh: make(chan []byte, 1), orderDetail: map[string]OrderInfo{
		"o1": {Side: "BUY", Locality: "ScaleUp", RelativeTo: "H100_0001", Instrument: "H100"},
	}}
	e.emitNewNodeEvent("H100_0002", OrderBook{}, "o1")
	var ev map[string]any
	if err := json.Unmarshal(<-e.eventCh, &ev); err != nil {
		t.Fatal(err)
	}
	if ev["locality"] != "ScaleUp" || ev["relativeTo"] != "H100_0001" {
		t.Fatalf("event = %v", ev)
	}
}
