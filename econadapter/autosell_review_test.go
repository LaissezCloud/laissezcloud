package ea

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// reviewMarket: one held node H100_0001 with a bid by others of 2.669; the
// LIMIT sell at the ask rests (the bid was taken by another holder in the same
// step). listStatus / deleteStatus make the GET of open orders and the cancel
// fail.
type reviewMarket struct {
	mu           sync.Mutex
	listStatus   int
	deleteStatus int
	posts        int
	deletes      int
	resting      map[string]bool
}

func (m *reviewMarket) handler(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case strings.HasPrefix(r.URL.Path, "/order-books/"):
		_ = json.NewEncoder(w).Encode(map[string]any{"bid": map[string]string{"2.669": "1", "0.5": "1"}, "ask": map[string]string{}})
	case r.Method == http.MethodPost:
		m.posts++
		id := "sell-" + string(rune('0'+m.posts))
		m.resting[id] = true
		_ = json.NewEncoder(w).Encode([]string{id})
	case r.Method == http.MethodGet:
		if m.listStatus != 0 {
			w.WriteHeader(m.listStatus)
			return
		}
		open := map[string]struct{}{}
		for id, ok := range m.resting {
			if ok {
				open[id] = struct{}{}
			}
		}
		_ = json.NewEncoder(w).Encode(open)
	case r.Method == http.MethodDelete:
		m.deletes++
		if m.deleteStatus != 0 {
			w.WriteHeader(m.deleteStatus)
			return
		}
		m.resting[r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]] = false
	}
}

func newReviewEA(t *testing.T, m *reviewMarket, calls *int) *EA {
	m.resting = map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(m.handler))
	t.Cleanup(srv.Close)
	e := &EA{cli: srv.Client(), Holdings: map[string]HeldNode{"H100_0001": {}},
		orderDetail: map[string]OrderInfo{}, openOrders: map[string]struct{}{},
		growQ: newQueue(), shrkQ: newQueue()}
	e.opts.ServerName = strings.TrimPrefix(srv.URL, "http://")
	e.state.TradingAccID = "acc"
	e.opts.AppRegistry.CalcPrice = func(NodeSpec, OrderBook, string) float64 { *calls++; return 0.69 }
	return e
}

// listOrders fails after the LIMIT sell was accepted: the order rests in the
// book unnoticed (nothing cancels it, it is not in orderDetail), and the node
// keeps shrkInProg=true, so it is never judged again while held.
func TestAutoSellListFailureWithdrawsAndUnmarks(t *testing.T) {
	m := &reviewMarket{listStatus: http.StatusInternalServerError}
	calls := 0
	e := newReviewEA(t, m, &calls)
	e.updatePrices(context.Background())
	m.listStatus = 0 // the market answers again
	e.updatePrices(context.Background())
	e.updatePrices(context.Background())
	if m.resting["sell-1"] {
		t.Errorf("LIMIT sell at stale ask 0.69 still resting after listOrders failed (cancels sent: %d)", m.deletes)
	}
	if e.Holdings["H100_0001"].shrkInProg {
		t.Errorf("held node stuck with shrkInProg=true")
	}
	if calls < 2 {
		t.Errorf("node priced %d time(s) in 3 passes: never judged again", calls)
	}
}

// The cancel fails (503 queue full, timeout): same outcome, and a release the
// tenant then requests (processShrink) is silently skipped.
func TestAutoSellCancelFailureRetriedAndReleaseServed(t *testing.T) {
	m := &reviewMarket{deleteStatus: http.StatusServiceUnavailable}
	calls := 0
	e := newReviewEA(t, m, &calls)
	e.updatePrices(context.Background())
	m.deleteStatus = 0
	e.updatePrices(context.Background())
	if calls < 2 {
		t.Errorf("node priced %d time(s) in 2 passes after a failed cancel", calls)
	}
	posts := m.posts
	e.opts.ReqTimeout = time.Hour
	e.shrkQ.checkNpush(queued{node: NodeSpec{NodeType: "H100_0001"}, arrivedAt: time.Now()})
	e.processShrink(context.Background())
	if m.posts == posts {
		t.Errorf("tenant-requested release of H100_0001 dropped (shrkInProg stuck)")
	}
}

// The cancel keeps failing: the sell stays tracked and is withdrawn at the
// first pass after the market answers again.
func TestAutoSellPendingCancelWithdrawnLater(t *testing.T) {
	m := &reviewMarket{deleteStatus: http.StatusServiceUnavailable}
	calls := 0
	e := newReviewEA(t, m, &calls)
	e.updatePrices(context.Background())
	if !m.resting["sell-1"] || len(e.sellOpen) != 1 {
		t.Fatalf("setup: sell-1 resting %v, tracked %v", m.resting["sell-1"], e.sellOpen)
	}
	m.deleteStatus = 0
	e.processShrink(context.Background())
	if m.resting["sell-1"] || len(e.sellOpen) != 0 {
		t.Fatalf("pending cancel not retried: resting %v tracked %v", m.resting["sell-1"], e.sellOpen)
	}
}
