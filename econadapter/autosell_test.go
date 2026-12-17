package ea

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// fakeSellMarket answers the order POST with one id and lists it as open
// unless filled; it records the posted orders and the cancels.
type fakeSellMarket struct {
	mu      sync.Mutex
	filled  bool
	posted  []map[string]any
	deleted []string
}

func (m *fakeSellMarket) handler(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch r.Method {
	case http.MethodPost:
		var body []map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.posted = append(m.posted, body...)
		_ = json.NewEncoder(w).Encode([]string{"sell-1"})
	case http.MethodGet:
		open := map[string]struct{}{}
		if !m.filled {
			open["sell-1"] = struct{}{}
		}
		_ = json.NewEncoder(w).Encode(open)
	case http.MethodDelete:
		m.deleted = append(m.deleted, r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:])
	}
}

func newSellEA(t *testing.T, m *fakeSellMarket) *EA {
	srv := httptest.NewServer(http.HandlerFunc(m.handler))
	t.Cleanup(srv.Close)
	e := &EA{cli: srv.Client()}
	e.opts.ServerName = strings.TrimPrefix(srv.URL, "http://")
	e.state.TradingAccID = "acc"
	return e
}

// The auto-sell offers the node at the tenant's ask (a LIMIT order), never
// at market: a sale judged against a bid that another seller took in the same
// step must not fill against the operator's floor bid below the ask.
func TestAutoSellIsALimitAtTheAsk(t *testing.T) {
	m := &fakeSellMarket{filled: true}
	e := newSellEA(t, m)
	sold, err := e.sellAtAsk(context.Background(), "H100_0001", 0.693)
	if err != nil || !sold {
		t.Fatalf("filled sell: sold %v err %v", sold, err)
	}
	o := m.posted[0]
	if o["type"] != "LIMIT" || o["side"] != "SELL" || int64(o["price"].(float64)*1000) != 693 || o["instrument"] != "H100_0001" {
		t.Fatalf("auto-sell order: %v", o)
	}
	if len(m.deleted) != 0 {
		t.Fatalf("a filled sell was cancelled: %v", m.deleted)
	}
}

// No bid at or above the ask is left (several holders answered one bid in the
// same step): the order is withdrawn and the node kept.
func TestAutoSellWithoutABidIsWithdrawn(t *testing.T) {
	m := &fakeSellMarket{filled: false}
	e := newSellEA(t, m)
	e.Holdings = map[string]HeldNode{"H100_0001": {}}
	sold, err := e.sellAtAsk(context.Background(), "H100_0001", 0.693)
	if err != nil || sold {
		t.Fatalf("unfilled sell: sold %v err %v", sold, err)
	}
	if len(m.deleted) != 1 || m.deleted[0] != "sell-1" {
		t.Fatalf("resting sell not withdrawn: %v", m.deleted)
	}
}
