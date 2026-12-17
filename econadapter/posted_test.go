package ea

import "testing"

func TestPostedPriceDecision(t *testing.T) {
	in := PostedInputs{Useful: true, Budget: 1000, HoldTicks: 300}
	if p, ok := PostedPriceDecision(1.43, "GROW", in, 0); !ok || p < 1.43 {
		t.Fatalf("affordable useful node refused: %v %v", p, ok)
	}
	// a budget that pays only part of the hold still buys the node: rule 1
	// already chose it as the most work within the budget, and the ledger
	// stops the tenant when the money runs out (
	// batch at 0.5x budget, 446 < 1.43 x 400)
	if _, ok := PostedPriceDecision(1.43, "GROW", PostedInputs{Useful: true, Budget: 446, HoldTicks: 400}, 0); !ok {
		t.Fatal("partly affordable useful node refused")
	}
	// existing rent counts for the next tick
	if _, ok := PostedPriceDecision(1.43, "GROW", PostedInputs{Useful: true, Budget: 2.9, HoldTicks: 300}, 1.43); !ok {
		t.Fatal("budget pays 1.43 + 1.43 for the next tick: accept")
	}
	if p, ok := PostedPriceDecision(1.43, "GROW", PostedInputs{Useful: true, Budget: 2.8, HoldTicks: 300}, 1.43); ok || p != floorBid {
		t.Fatalf("budget below one more tick accepted: %v", p)
	}
	// not useful -> do not buy, whatever the budget
	if _, ok := PostedPriceDecision(0.5, "GROW", PostedInputs{Budget: 1e9, HoldTicks: 1}, 0); ok {
		t.Fatal("useless node accepted")
	}
	// the decision does not depend on any bid the tenant would make in LFC: only posted, budget, hold
	// SHRINK: keep when useful or protected (ask above rent), release otherwise (ask below rent)
	if p, _ := PostedPriceDecision(1.43, "SHRINK", PostedInputs{Useful: true}, 0); !(p > 1.43) {
		t.Fatalf("useful held node would be sold: ask %v", p)
	}
	if p, _ := PostedPriceDecision(1.43, "SHRINK", PostedInputs{Protected: true}, 0); !(p > 1.43) {
		t.Fatalf("protected node would be sold: ask %v", p)
	}
	if p, _ := PostedPriceDecision(1.43, "SHRINK", PostedInputs{}, 0); !(p < 1.43) {
		t.Fatalf("useless node kept: ask %v", p)
	}
}

func TestReduceDepthPosted(t *testing.T) {
	ob, err := reduceDepth(bookDepth{Ask: map[string]string{"1.430": "1"}, Rent: "1.430"}, nil)
	if err != nil || ob.Posted != 1.43 || ob.Rent != 1.43 {
		t.Fatalf("fcfs book: %+v %v", ob, err)
	}
	ob, err = reduceDepth(bookDepth{Bid: map[string]string{"0.800": "1"}}, nil)
	if err != nil || ob.Posted != 0 || ob.Rent != 0.8 {
		t.Fatalf("lfc book must not look posted: %+v %v", ob, err)
	}
}

func TestParseBook(t *testing.T) {
	// exchange depth, as the tenant passthrough receives it
	ob, err := ParseBook([]byte(`{"ask":{"1.430":"2"},"bid":{"0.900":"1","1.200":"1"}}`))
	if err != nil || ob.BestAsk != 1.43 || ob.BestBid != 1.2 || ob.Rent != 1.2 {
		t.Fatalf("depth: %+v %v", ob, err)
	}
	ob, err = ParseBook([]byte(`{"ask":{},"bid":{},"rent":"1.430"}`))
	if err != nil || ob.Posted != 1.43 {
		t.Fatalf("posted: %+v %v", ob, err)
	}
	// reduced form passes through
	ob, err = ParseBook([]byte(`{"BestBidPrice":0.5,"BestAskPrice":0.7}`))
	if err != nil || ob.BestBid != 0.5 || ob.BestAsk != 0.7 {
		t.Fatalf("reduced: %+v %v", ob, err)
	}
	if _, err = ParseBook([]byte(`not json`)); err == nil {
		t.Fatal("garbage accepted")
	}
}
