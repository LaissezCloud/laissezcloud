package ea

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A fill that arrives before submitBuy has recorded the order (the market
// matches at once, before the order POST returns) still yields a node.added
// event with the scope the order was requested at.
func TestNodeAddedWaitsForOrderRecord(t *testing.T) {
	e := &EA{eventCh: make(chan []byte, 4), orderDetail: map[string]OrderInfo{}}
	go func() {
		e.waitOrderDetail("oid-1", time.Second)
		e.emitNewNodeEvent("H100_0001", OrderBook{}, "oid-1")
	}()
	time.Sleep(30 * time.Millisecond) // the fill is being handled; the POST has not returned yet
	e.orderMu.Lock()
	e.orderDetail["oid-1"] = OrderInfo{Side: "BUY", Locality: "SameSocket", RelativeTo: "H100_0002", Instrument: "H100"}
	e.orderMu.Unlock()
	select {
	case b := <-e.eventCh:
		var ev map[string]any
		_ = json.Unmarshal(b, &ev)
		if ev["locality"] != "SameSocket" || ev["relativeTo"] != "H100_0002" {
			t.Fatalf("node.added lost the scope: %s", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no node.added event")
	}
	if e.waitOrderDetail("never", 20*time.Millisecond) {
		t.Fatal("unknown order reported as recorded")
	}
}

// The market grants a node and takes it back at once (preemption), and then
// grants it again: the tenant hears of it in that order, although a fill is
// answered before it is announced, and the market never waits for that.
func TestNodeNoticesKeepTheMarketsOrder(t *testing.T) {
	e, _ := newLevelEA(t)
	e.Holdings = map[string]HeldNode{}
	e.eventCh = make(chan []byte, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/grow-success" {
			e.handleGrowSuccess()(w, r)
		} else {
			e.handleShrinkSuccess()(w, r)
		}
	}))
	defer srv.Close()
	post := func(path, order string) {
		t.Helper()
		start := time.Now()
		resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(`{"instrument":"H100_0002","order_id":"`+order+`"}`))
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("%s: %v %v", path, resp, err)
		}
		resp.Body.Close()
		if d := time.Since(start); d > orderDetailWait/2 {
			t.Fatalf("%s kept the market waiting for %v", path, d)
		}
	}
	post("/grow-success", "o1") // o1 is not recorded yet
	post("/shrink-success", "preempted!")
	post("/grow-success", "o2")
	for i, want := range []string{"node.added", "node.removed", "node.added"} {
		select {
		case b := <-e.eventCh:
			var ev map[string]any
			_ = json.Unmarshal(b, &ev)
			if ev["type"] != want {
				t.Fatalf("event %d is %v, want %s", i+1, ev["type"], want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("event %d (%s) missing", i+1, want)
		}
	}
	if _, held := e.Holdings["H100_0002"]; !held {
		t.Fatal("the node granted last is not held")
	}
}
