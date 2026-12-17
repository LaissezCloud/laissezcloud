package api

import (
	"context"
	"fmt"
	"sync"
	"testing"

	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
)

// The matching goroutine marks nodes busy (shr.SetBusy) while HTTP handlers
// read the node map: listing instruments iterates it, an order-book request
// with a locality looks up its reference node. Unguarded, either stops the
// exchange ("concurrent map iteration and map write" / "concurrent map read
// and map write"); run with -race.
func TestNodeMapReadersVsSetBusy(t *testing.T) {
	saved := shr.NodeMap
	defer func() { shr.NodeMap = saved }()
	shr.NodeMap = map[string]shr.Node{}
	for i := 0; i < 16; i++ {
		n := fmt.Sprintf("H100_%04d", i+1)
		shr.NodeMap[n] = shr.Node{Name: n, Type: "H100"}
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			shr.SetBusy(fmt.Sprintf("H100_%04d", i%16+1), i%2 == 0)
		}
	}()
	s := NewMarketService()
	for i := 0; i < 2000; i++ {
		if _, err := s.ListNodes(context.Background()); err != nil {
			t.Fatal(err)
		}
		// unknown book: returns an error after the reference-node lookup
		_, _ = s.BookDepth(context.Background(), "NOBOOK", GetOrderBookRequest{Locality: SCALE_OUT, RelTo: "H100_0001"})
	}
	close(stop)
	wg.Wait()
}
