package api

import (
	"fmt"
	"sync"
	"testing"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
)

// The clip looks up an order while the matching goroutine adds and removes
// others; without BookMu this stops the exchange ("concurrent map read and
// map write"). Run with -race.
func TestClampReadsBookUnderLock(t *testing.T) {
	t.Setenv("LFC_MAX_BID_INCREASE", "0.5")
	ob := mtg.NewOrderBook("clamp-test", nil)
	if _, err := ob.Process(mtg.NewLimitOrder("mine", mtg.Buy, mtg.FromInt(1), mtg.FromInt(1), mtg.GTC, "")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20000; i++ {
			id := fmt.Sprint(i)
			shr.BookMu.Lock()
			ob.Process(mtg.NewLimitOrder(id, mtg.Buy, mtg.FromInt(1), mtg.FromFloat(0.5), mtg.GTC, ""))
			ob.CancelOrder(id)
			shr.BookMu.Unlock()
		}
	}()
	for i := 0; i < 20000; i++ {
		got, err := clampBuyLimitRequest(Order{Side: BUY, Type: LIMIT, Price: 3}, ob, "mine")
		if err != nil || got.Price != 1.5 {
			t.Fatalf("price %v, err %v; want 1.5", got.Price, err)
		}
	}
	wg.Wait()
}
