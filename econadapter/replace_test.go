package ea

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// fakeReplaceMarket answers a REPLACE like the lfc market: 409 when the order
// is no longer resting, else the order id.
type fakeReplaceMarket struct {
	mu       sync.Mutex
	resting  map[string]bool
	replaces int
}

func (m *fakeReplaceMarket) handler(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	m.replaces++
	id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	if !m.resting[id] {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode("order is no longer resting: " + id)
		return
	}
	_ = json.NewEncoder(w).Encode([]string{id})
}

func newReplaceEA(t *testing.T, m *fakeReplaceMarket) *EA {
	srv := httptest.NewServer(http.HandlerFunc(m.handler))
	t.Cleanup(srv.Close)
	e := &EA{cli: srv.Client(), orderDetail: map[string]OrderInfo{}, openOrders: map[string]struct{}{}}
	e.opts.ServerName = strings.TrimPrefix(srv.URL, "http://")
	e.state.TradingAccID = "acc"
	return e
}

// A reprice of a resting order is unchanged: same id, new price recorded.
func TestReplaceRestingOrderReprices(t *testing.T) {
	m := &fakeReplaceMarket{resting: map[string]bool{"o1": true}}
	e := newReplaceEA(t, m)
	e.orderDetail["o1"] = OrderInfo{Side: "BUY", Type: "LIMIT", Price: 0.6, Instrument: "H100"}
	e.openOrders["o1"] = struct{}{}
	if err := e.replaceOrderWithBuy(context.Background(), "o1", NodeSpec{NodeType: "H100"}, 0.7, true); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.openOrders["o1"]; !ok || e.orderDetail["o1"].Price != 0.7 {
		t.Fatalf("resting order after reprice: open %v detail %+v", ok, e.orderDetail["o1"])
	}
}

// The order filled before the reprice arrived. The market refuses
// (409); the EA drops the order from its open list, does not retry, and
// does not treat it as a refused GROW.
func TestReplaceOfFilledOrderIsDropped(t *testing.T) {
	m := &fakeReplaceMarket{resting: map[string]bool{}}
	e := newReplaceEA(t, m)
	e.orderDetail["o2"] = OrderInfo{Side: "BUY", Type: "LIMIT", Price: 0.6, Instrument: "H100"}
	e.openOrders["o2"] = struct{}{}
	err := e.replaceOrderWithBuy(context.Background(), "o2", NodeSpec{NodeType: "H100"}, 0.7, true)
	if !errors.Is(err, errOrderGone) {
		t.Fatalf("want errOrderGone, got %v", err)
	}
	if _, ok := e.openOrders["o2"]; ok {
		t.Fatal("refused replace left the order in the open list")
	}
	if e.orderDetail["o2"].Price != 0.6 {
		t.Fatalf("refused replace changed the order record: %+v", e.orderDetail["o2"])
	}
	if m.replaces != 1 {
		t.Fatalf("replace retried: %d requests", m.replaces)
	}
}
