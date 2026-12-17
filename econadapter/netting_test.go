package ea

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// levelMarket stores each LIMIT price as the lfc market does: thousandths by
// truncation (fpdecimal.FromFloat with 3 fraction digits). The node book
// H100_0001 shows every resting bid (the exchange appends type-level bids to
// each node book), keyed like the market's depth ("1.005").
type levelMarket struct {
	mu     sync.Mutex
	n      int
	raw    map[string]float64
	level  map[string]int64
	asSell map[string]bool
}

func (m *levelMarket) handler(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case strings.HasPrefix(r.URL.Path, "/order-books/"):
		qty := map[string]int{}
		for id, k := range m.level {
			if !m.asSell[id] {
				qty[fmt.Sprintf("%d.%03d", k/1000, k%1000)]++
			}
		}
		bid := map[string]string{}
		for lv, q := range qty {
			bid[lv] = fmt.Sprint(q)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"bid": bid, "ask": map[string]string{}})
	case r.Method == http.MethodPost:
		var body []map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		if !strings.Contains(r.URL.Path, "/id/") {
			m.n++
			id = fmt.Sprintf("o%d", m.n)
		}
		p := body[0]["price"].(float64)
		m.raw[id] = p
		m.level[id] = int64(p * 1000) // the market's conversion
		m.asSell[id] = body[0]["side"] == "SELL"
		_ = json.NewEncoder(w).Encode([]string{id})
	case r.Method == http.MethodGet:
		open := map[string]struct{}{}
		for id := range m.level {
			open[id] = struct{}{}
		}
		_ = json.NewEncoder(w).Encode(open)
	case r.Method == http.MethodDelete:
		id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		delete(m.level, id)
	}
}

func newLevelEA(t *testing.T) (*EA, *levelMarket) {
	m := &levelMarket{raw: map[string]float64{}, level: map[string]int64{}, asSell: map[string]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(m.handler))
	t.Cleanup(srv.Close)
	e := &EA{cli: srv.Client(), orderDetail: map[string]OrderInfo{}, openOrders: map[string]struct{}{},
		Holdings: map[string]HeldNode{"H100_0001": {}}}
	e.opts.ServerName = strings.TrimPrefix(srv.URL, "http://")
	e.state.TradingAccID = "acc"
	return e, m
}

// gridPrices: a dense grid over the prices tenants bid, plus single cases.
func gridPrices() []float64 {
	ps := []float64{1.005, 1.0059, 0.6935, 0.5, 0.3, 1.43, 0.86, 2.669523, 1.868757, 2.003755}
	for i := 0; i < 3000; i++ {
		ps = append(ps, 0.3+float64(i)*0.0031337)
	}
	for k := 295; k < 1300; k++ { // every level and its neighbourhood
		ps = append(ps, float64(k)/1000, float64(k)/1000-1e-12, float64(k)/1000+1e-12)
	}
	return ps
}

// Own-bid netting agrees with the market by construction: for every price,
// submitted or replaced, the EA's own bid is netted out of the node book (the
// rent by others is 0 with no other bidder), and the level stored is the
// floor of the price, never more than one thousandth below it.
func TestOwnBidNettedAtTheStoredLevel(t *testing.T) {
	for _, p := range gridPrices() {
		e, m := newLevelEA(t)
		if err := e.submitBuy(context.Background(), NodeSpec{NodeType: "H100", Locality: "Anywhere"}, p, true); err != nil {
			t.Fatal(err)
		}
		e.openOrders["o1"] = struct{}{}
		check := func(what string, p float64) {
			t.Helper()
			k := m.level["o1"]
			if d := p*1000 - float64(k); d < -1e-6 || d >= 1+1e-6 {
				t.Fatalf("%s %.10f: stored level %d is not the price's level", what, p, k)
			}
			if k != int64(math.Round(m.raw["o1"]*1000-0.5)) || k != int64(math.Floor(m.raw["o1"]*1000)) {
				t.Fatalf("%s %.10f: sent %v, which another conversion would store elsewhere", what, p, m.raw["o1"])
			}
			ob, err := e.fetchBookExcludingOwn(context.Background(), "H100_0001")
			if err != nil {
				t.Fatal(err)
			}
			if ob.Rent != 0 {
				t.Fatalf("%s %.10f (level %d): own bid counted as rent by others: %.3f", what, p, k, ob.Rent)
			}
		}
		check("submit", p)
		p2 := p*1.37 + 0.0004
		if err := e.replaceOrderWithBuy(context.Background(), "o1", NodeSpec{NodeType: "H100", Locality: "Anywhere"}, p2, true); err != nil {
			t.Fatal(err)
		}
		check("replace", p2)
	}
}

// A bid by another tenant at the same level is still rent.
func TestOtherBidAtOwnLevelStillCounts(t *testing.T) {
	e, m := newLevelEA(t)
	if err := e.submitBuy(context.Background(), NodeSpec{NodeType: "H100"}, 1.0059, true); err != nil {
		t.Fatal(err)
	}
	e.openOrders["o1"] = struct{}{}
	m.level["other"] = 1005
	m.level["other2"] = 1004
	ob, err := e.fetchBookExcludingOwn(context.Background(), "H100_0001")
	if err != nil {
		t.Fatal(err)
	}
	if ob.Rent != 1.005 {
		t.Fatalf("rent by others: want 1.005, got %.3f", ob.Rent)
	}
}

// The LIMIT sell rests at the level of the ask (never above it), as the bids do.
func TestLimitSellAtTheAsksLevel(t *testing.T) {
	for _, ask := range gridPrices()[:400] {
		e, m := newLevelEA(t)
		if _, err := e.sellAtAsk(context.Background(), "H100_0001", ask); err != nil {
			t.Fatal(err)
		}
		_, k := marketPrice(ask, true)
		if m.raw["o1"] == 0 || int64(m.raw["o1"]*1000) != k || int64(math.Round(m.raw["o1"]*1000-0.5)) != k {
			t.Fatalf("ask %.10f: sent %v, stored %d, EA's level %d", ask, m.raw["o1"], int64(m.raw["o1"]*1000), k)
		}
		if d := ask*1000 - float64(k); d < -1e-6 || d >= 1+1e-6 {
			t.Fatalf("ask %.10f: level %d", ask, k)
		}
	}
}

// FCFS markets compare the limit as a float with the posted price: the raw
// price is sent unchanged there.
func TestPostedMarketGetsTheRawPrice(t *testing.T) {
	for _, p := range gridPrices()[:400] {
		e, m := newLevelEA(t)
		if err := e.submitBuy(context.Background(), NodeSpec{NodeType: "H100"}, p, false); err != nil {
			t.Fatal(err)
		}
		if err := e.replaceOrderWithBuy(context.Background(), "o1", NodeSpec{NodeType: "H100"}, p+0.01, false); err != nil {
			t.Fatal(err)
		}
		if m.raw["o1"] != p+0.01 {
			t.Fatalf("posted market: sent %v for %v", m.raw["o1"], p+0.01)
		}
	}
}
