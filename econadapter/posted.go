package ea

import "log"

// Buying at a posted price.
//
// In FCFS and FCFS-P the market posts the price it will bill (list, or the
// preemptible discount), so a tenant does not bid: it decides whether to take
// the node at that price. It takes it when the node is useful and its
// remaining budget pays the posted price, on top of the rent it already pays,
// for the next tick. Which node, and whether it finishes within the budget,
// rule 1 (deadline first, then cost; "if none finishes, the most work within
// the budget") has already decided when it chose the request, and the hard
// spend ledger stops the tenant when the money runs out -- as in
// LaissezCloud, where the bid is capped per tick. It keeps a held node while
// the node is useful (or protected) and gives it up otherwise. The tenant's
// LaissezCloud opening bid plays no part. One rule for every tenant type; the
// only per-tenant inputs are the tenant's own facts (PostedInputs).

// PostedInputs are the tenant's facts the rule needs.
type PostedInputs struct {
	Useful    bool    // the node adds throughput the tenant needs (GROW) / its loss opens a shortfall (SHRINK)
	Protected bool    // SHRINK: the tenant must keep it (reconfiguring, last replica)
	Budget    float64 // remaining budget
	HoldTicks int     // ticks the tenant plans to hold the node if it gets it (logged only)
}

// floorBid is the "do not buy / release" price (the matching engine treats 0
// as a market order); a posted-price market refuses it.
const floorBid = 0.01

// postedAcceptMargin keeps an accepted bid at or above the posted price after
// the market's 3-decimal price formatting; the market bills the posted price,
// not the bid.
const postedAcceptMargin = 0.001

// PostedPriceDecision returns the order price under the posted-price rule.
// committedRent is the rent the tenant already pays per tick for its holdings.
func PostedPriceDecision(posted float64, gs string, in PostedInputs, committedRent float64) (price float64, accept bool) {
	switch gs {
	case "SHRINK":
		if in.Protected || in.Useful {
			return posted + postedAcceptMargin, true // ask above the rent: keep
		}
		return floorBid, false // ask below the rent: release
	default: // GROW
		if !in.Useful {
			return floorBid, false
		}
		// One tick, not the whole hold: a budget that pays for only part of
		// the remaining work still buys that part (deadline rule 1, fsms/deadline.go).
		if in.Budget >= committedRent+posted {
			return posted + postedAcceptMargin, true
		}
		return floorBid, false
	}
}

// calcPrice is the single entry point for order prices: the posted-price rule
// when the market posts a price and the tenant supplies PostedInputs, else the
// tenant's own CalcPrice (LaissezCloud bidding).
func (e *EA) calcPrice(n NodeSpec, book OrderBook, gs string) float64 {
	if book.Posted > 0 && e.opts.AppRegistry.PostedInputs != nil {
		in := e.opts.AppRegistry.PostedInputs(n, gs)
		committed := 0.0
		if gs != "SHRINK" {
			committed = e.BillingSnapshot()
		}
		price, ok := PostedPriceDecision(book.Posted, gs, in, committed)
		log.Printf("[posted-price] gs=%s node=%s posted=%.3f useful=%v protected=%v budget=%.2f hold=%d committed_rent=%.3f accept=%v price=%.3f",
			gs, n.NodeType, book.Posted, in.Useful, in.Protected, in.Budget, in.HoldTicks, committed, ok, price)
		return price
	}
	return e.opts.AppRegistry.CalcPrice(n, book, gs)
}
