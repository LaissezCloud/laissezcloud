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
	"time"
)

// shrinkMarket answers a tenant's MARKET sell with postStatus; with
// leaveOrder, the failed POST nevertheless left an order "lost-1" resting
// (a request that timed out on the client but was queued at the market).
type shrinkMarket struct {
	mu         sync.Mutex
	postStatus int
	leaveOrder bool
	posts      int
	open       map[string]bool
	deleted    []string
}

func (m *shrinkMarket) handler(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch r.Method {
	case http.MethodPost:
		m.posts++
		if m.leaveOrder {
			m.open["lost-1"] = true
		}
		if m.postStatus != 0 {
			w.WriteHeader(m.postStatus)
			_ = json.NewEncoder(w).Encode("failed")
			return
		}
		_ = json.NewEncoder(w).Encode([]string{"m-1"})
	case http.MethodGet:
		out := map[string]struct{}{}
		for id, ok := range m.open {
			if ok {
				out[id] = struct{}{}
			}
		}
		_ = json.NewEncoder(w).Encode(out)
	case http.MethodDelete:
		id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		m.deleted = append(m.deleted, id)
		m.open[id] = false
	}
}

func newShrinkEA(t *testing.T, m *shrinkMarket) *EA {
	m.open = map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(m.handler))
	t.Cleanup(srv.Close)
	e := &EA{cli: srv.Client(), Holdings: map[string]HeldNode{"H100_0001": {}},
		orderDetail: map[string]OrderInfo{"b-1": {Side: "BUY", Type: "LIMIT", Instrument: "H100"}},
		openOrders:  map[string]struct{}{}, growQ: newQueue(), shrkQ: newQueue()}
	e.opts.ServerName = strings.TrimPrefix(srv.URL, "http://")
	e.state.TradingAccID = "acc"
	e.opts.ReqTimeout = time.Hour
	e.shrkQ.push(queued{node: NodeSpec{NodeType: "H100_0001"}, arrivedAt: time.Now()})
	return e
}

// A refused tenant shrink (4xx: nothing executed) is unmarked and submitted
// again at the next pass.
func TestTenantShrinkRefusedIsRetried(t *testing.T) {
	m := &shrinkMarket{postStatus: http.StatusBadRequest}
	e := newShrinkEA(t, m)
	e.processShrink(context.Background())
	if e.Holdings["H100_0001"].shrkInProg {
		t.Fatal("node left marked after a refused sell")
	}
	m.postStatus = 0
	e.processShrink(context.Background())
	if m.posts != 2 {
		t.Fatalf("refused shrink not submitted again: %d posts", m.posts)
	}
}

// A 5xx is an answer: the node is unmarked and offered again at the next
// pass; an open order without a record (the market may have stored one before
// failing) is withdrawn, the EA's own BUY is left alone.
func TestTenantShrink5xxSweepsAndRetries(t *testing.T) {
	m := &shrinkMarket{postStatus: http.StatusInternalServerError, leaveOrder: true}
	e := newShrinkEA(t, m)
	m.open["b-1"] = true
	e.processShrink(context.Background())
	if e.Holdings["H100_0001"].shrkInProg {
		t.Fatal("node left marked after a failed sell")
	}
	if m.open["lost-1"] || !m.open["b-1"] {
		t.Fatalf("sweep: lost-1 open %v (want withdrawn), own BUY b-1 open %v (want kept)", m.open["lost-1"], m.open["b-1"])
	}
	m.postStatus, m.leaveOrder = 0, false
	e.processShrink(context.Background())
	if m.posts != 2 {
		t.Fatalf("held node not offered again at the next pass: %d posts", m.posts)
	}
}

// No answer at all (the connection dropped; the request may still be queued
// at the market): the node is unmarked but not offered again until the window
// has passed; then it is, if still held, and not if the market sold it.
func TestTenantShrinkNoAnswerWaits(t *testing.T) {
	m := &shrinkMarket{}
	e := newShrinkEA(t, m)
	drop := true
	inner := e.cli.Transport
	e.cli.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if drop && r.Method == http.MethodPost {
			m.mu.Lock()
			m.posts++
			m.open["lost-1"] = true
			m.mu.Unlock()
			return nil, errors.New("connection reset")
		}
		return inner.RoundTrip(r)
	})
	e.processShrink(context.Background())
	if e.Holdings["H100_0001"].shrkInProg || m.open["lost-1"] {
		t.Fatalf("after no answer: marked %v, stray order open %v", e.Holdings["H100_0001"].shrkInProg, m.open["lost-1"])
	}
	drop = false
	e.processShrink(context.Background())
	if m.posts != 1 {
		t.Fatalf("node offered again while the first sell may still execute: %d posts", m.posts)
	}
	e.sellMu.Lock()
	e.sellWait["H100_0001"] = time.Now().Add(-time.Second)
	e.sellMu.Unlock()
	e.processShrink(context.Background())
	if m.posts != 2 {
		t.Fatalf("held node not offered again after the window: %d posts", m.posts)
	}
}

// The market sold the node after all: its notification removed the node, and
// the retry finds it gone.
func TestTenantShrinkRetrySkipsSoldNode(t *testing.T) {
	m := &shrinkMarket{postStatus: http.StatusInternalServerError}
	e := newShrinkEA(t, m)
	e.processShrink(context.Background())
	delete(e.Holdings, "H100_0001")
	m.postStatus = 0
	e.processShrink(context.Background())
	if m.posts != 1 || len(e.sellRetry) != 0 {
		t.Fatalf("sold node sold again: %d posts, retry %v", m.posts, e.sellRetry)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
