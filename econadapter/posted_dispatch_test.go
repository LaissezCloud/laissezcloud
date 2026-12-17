package ea

import "testing"

// In a posted market (fcfs, fcfs-preempt, fcfs-spot) the EA decides by the
// posted-price rule from the tenant's PostedInputs and never asks the tenant's
// LaissezCloud price (CalcPrice), so a change to that price (e.g. train's run
// value per work) does not reach the FCFS arms.
func TestPostedBookNeverAsksTheTenantPrice(t *testing.T) {
	e := &EA{opts: Options{AppRegistry: Registry{
		CalcPrice: func(NodeSpec, OrderBook, string) float64 {
			t.Fatal("CalcPrice called on a posted book")
			return 0
		},
		PostedInputs: func(NodeSpec, string) PostedInputs {
			return PostedInputs{Useful: true, Budget: 1000, HoldTicks: 10}
		},
	}}}
	for _, gs := range []string{"GROW", "SHRINK"} {
		got := e.calcPrice(NodeSpec{NodeType: "A100"}, OrderBook{Posted: 0.86, Rent: 0.86}, gs)
		want, _ := PostedPriceDecision(0.86, gs, PostedInputs{Useful: true, Budget: 1000, HoldTicks: 10}, 0)
		if got != want {
			t.Fatalf("%s: price %.3f, want the posted rule's %.3f", gs, got, want)
		}
	}
	called := false
	e.opts.AppRegistry.CalcPrice = func(NodeSpec, OrderBook, string) float64 { called = true; return 1.23 }
	if p := e.calcPrice(NodeSpec{NodeType: "A100"}, OrderBook{BestBid: 0.5}, "GROW"); !called || p != 1.23 {
		t.Fatalf("lfc book: CalcPrice not used (%v, %.3f)", called, p)
	}
}
