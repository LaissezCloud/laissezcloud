package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
)

// With real callbacks (each party on its own loopback address, port 8080 as
// the market expects): the tie case notifies, in order, the operator that it
// bought the node back, the seller that it sold, the tied bidder that it got
// the node, and the operator that it sold it again.
func TestCounterOrderTieCallbacks(t *testing.T) {
	type call struct{ who, path, instrument, order string }
	var mu sync.Mutex
	var calls []call
	hosts := map[string]string{"127.0.0.2": "operator", "127.0.0.3": "seller", "127.0.0.4": "bidder"}
	for addr, who := range hosts {
		ln, err := net.Listen("tcp", addr+":8080")
		if err != nil {
			t.Skipf("loopback %s:8080 not available: %v", addr, err)
		}
		who := who
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var p struct {
				Instrument string `json:"instrument"`
				OrderID    string `json:"order_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&p)
			mu.Lock()
			calls = append(calls, call{who, r.URL.Path, p.Instrument, p.OrderID})
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
		})}
		go srv.Serve(ln)
		t.Cleanup(func() { srv.Close() })
	}
	typ, node := world(t)
	is_scalability_test = false
	t.Cleanup(func() { is_scalability_test = true })
	rootClient = http.Client{Timeout: 5 * time.Second}
	shr.Climu.Lock()
	shr.Clients["MASTER"].AppId = "127.0.0.2"
	shr.Clients["holder"].AppId = "127.0.0.3"
	shr.Clients["b"].AppId = "127.0.0.4"
	shr.Climu.Unlock()
	_ = submit(t, "MASTER", "M", node, lim("M", mtg.Buy, 1.2))
	_ = submit(t, "b", "B1", typ, lim("B1", mtg.Buy, 1.2))
	calls = nil
	if err := new_order_logic(shr.Job{CTX: context.Background(), OrderID: "S", TradingAccID: "holder", Book: node, Body: mtg.NewMarketOrder("S", mtg.Sell, mtg.FromFloat(1))}); err != nil {
		t.Fatalf("sell: %v", err)
	}
	want := []call{
		{"operator", "/grow-success", "H100_0001", "M"},
		{"seller", "/shrink-success", "H100_0001", "S"},
		{"bidder", "/grow-success", "H100_0001", "B1"},
		{"operator", "/shrink-success", "H100_0001", "M"},
	}
	var got []string
	for _, c := range calls {
		got = append(got, strings.Join([]string{c.who, c.path, c.instrument, c.order}, " "))
	}
	if len(calls) != len(want) {
		t.Fatalf("callbacks: %v", got)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Fatalf("callback %d: got %v, want %v (all: %v)", i, calls[i], want[i], got)
		}
	}
	if node.GetBestBid() != 1.2 || shr.OrderRootBook["M"].Side != mtg.Buy || !shr.NodeMap["H100_0001"].Busy {
		t.Fatalf("after: bid %v side %v busy %v", node.GetBestBid(), shr.OrderRootBook["M"].Side, shr.NodeMap["H100_0001"].Busy)
	}
}
