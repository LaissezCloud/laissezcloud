package api

import (
	"context"
	"testing"

	"github.com/nikolaydubina/fpdecimal"
	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
)

type captureEnqueuer struct {
	job shr.Job
}

func (e *captureEnqueuer) Enqueue(job shr.Job) bool {
	e.job = job
	if job.Ack != nil {
		job.Ack <- nil
	}
	return true
}

func TestReplaceTradeOfIdMasterCanonicalizesSchedulerOwnedFields(t *testing.T) {
	origClients := shr.Clients
	origOrderRootBook := shr.OrderRootBook
	origObByName := shr.ObByName
	origObByType := shr.ObByType
	t.Cleanup(func() {
		shr.Clients = origClients
		shr.OrderRootBook = origOrderRootBook
		shr.ObByName = origObByName
		shr.ObByType = origObByType
	})

	shr.Clients = map[string]*shr.TradingAccount{
		"MASTER": {
			AppId:  "MASTER",
			Orders: map[string]struct{}{},
		},
	}
	exactBook := mtg.NewOrderBook("H100_0008", nil)
	shr.ObByName = map[string]*mtg.OrderBook{
		"H100_0008": exactBook,
	}
	shr.ObByType = map[string]*mtg.OrderBook{
		"H100": mtg.NewOrderBook("H100", nil),
	}
	shr.OrderRootBook = map[string]*shr.RootInfo{
		"master-order-1": {
			TAID: "MASTER",
			Side: mtg.Buy,
			ROB:  exactBook,
		},
	}

	q := &captureEnqueuer{}
	svc := &OrderService{q: q}

	resp, err := svc.ReplaceOrder(context.Background(), "MASTER", "master-order-1", []Order{{
		Instrument:  "H100",
		Locality:    ANYWHERE,
		RelTo:       "H100_0001",
		Side:        SELL,
		Type:        MARKET,
		TimeInForce: IOC,
		Amount:      1,
		Price:       47.625,
	}})
	if err != nil {
		t.Fatalf("ReplaceOrder returned error: %v", err)
	}

	if q.job.ReqType != shr.MREPLACE {
		t.Fatalf("expected MASTER replace job, got %q", q.job.ReqType)
	}
	if q.job.Book != exactBook {
		t.Fatalf("expected canonical exact-node book, got %#v", q.job.Book)
	}
	if q.job.Body == nil {
		t.Fatal("expected enqueued order body")
	}
	if q.job.Body.ID() != "master-order-1" {
		t.Fatalf("expected replace order id to stay stable, got %q", q.job.Body.ID())
	}
	if q.job.Body.Side() != mtg.Buy {
		t.Fatalf("expected scheduler-authoritative BUY side, got %v", q.job.Body.Side())
	}
	if q.job.Body.Price().LessThanOrEqual(fpdecimal.Zero) {
		t.Fatalf("expected LIMIT replace with positive price, got %s", q.job.Body.Price().String())
	}

	replaceResp, ok := resp.Body.(ReplaceTradeResponse)
	if !ok {
		t.Fatalf("expected ReplaceTradeResponse, got %#v", resp.Body)
	}
	if replaceResp.EffectiveSide != BUY {
		t.Fatalf("expected effective BUY side, got %q", replaceResp.EffectiveSide)
	}
	if replaceResp.EffectiveInstrument != "H100_0008" {
		t.Fatalf("expected exact-node effective instrument, got %q", replaceResp.EffectiveInstrument)
	}
}

func TestCreateTradeClipsBuyLimitIncreaseAgainstCurrentBid(t *testing.T) {
	t.Setenv("LFC_MAX_BID_INCREASE", "2.0")

	origClients := shr.Clients
	origObByType := shr.ObByType
	t.Cleanup(func() {
		shr.Clients = origClients
		shr.ObByType = origObByType
	})

	shr.Clients = map[string]*shr.TradingAccount{
		"app-1": {AppId: "app-1", Orders: map[string]struct{}{}},
	}
	book := mtg.NewOrderBook("H100", nil)
	if _, err := book.Process(mtg.NewLimitOrder("seed-bid", mtg.Buy, fpdecimal.FromInt(1), fpdecimal.FromInt(10), mtg.GTC, "")); err != nil {
		t.Fatalf("failed seeding book: %v", err)
	}
	shr.ObByType = map[string]*mtg.OrderBook{"H100": book}

	q := &captureEnqueuer{}
	svc := &OrderService{q: q}
	_, err := svc.PlaceOrders(context.Background(), "app-1", []Order{{
		Instrument:  "H100",
		Locality:    ANYWHERE,
		Side:        BUY,
		Type:        LIMIT,
		TimeInForce: GTC,
		Amount:      1,
		Price:       25.0,
	}})
	if err != nil {
		t.Fatalf("PlaceOrders returned error: %v", err)
	}
	if q.job.Body == nil {
		t.Fatal("expected enqueued order")
	}
	if got := q.job.Body.Price().Float64(); got != 12.0 {
		t.Fatalf("expected clipped price 12.0, got %.3f", got)
	}
}

func TestCreateTradeLeavesBuyLimitUnchangedWhenNoCurrentBid(t *testing.T) {
	t.Setenv("LFC_MAX_BID_INCREASE", "2.0")

	origClients := shr.Clients
	origObByType := shr.ObByType
	t.Cleanup(func() {
		shr.Clients = origClients
		shr.ObByType = origObByType
	})

	shr.Clients = map[string]*shr.TradingAccount{
		"app-1": {AppId: "app-1", Orders: map[string]struct{}{}},
	}
	book := mtg.NewOrderBook("H100", nil)
	shr.ObByType = map[string]*mtg.OrderBook{"H100": book}

	q := &captureEnqueuer{}
	svc := &OrderService{q: q}
	_, err := svc.PlaceOrders(context.Background(), "app-1", []Order{{
		Instrument:  "H100",
		Locality:    ANYWHERE,
		Side:        BUY,
		Type:        LIMIT,
		TimeInForce: GTC,
		Amount:      1,
		Price:       25.0,
	}})
	if err != nil {
		t.Fatalf("PlaceOrders returned error: %v", err)
	}
	if got := q.job.Body.Price().Float64(); got != 25.0 {
		t.Fatalf("expected unclipped price 25.0, got %.3f", got)
	}
}

func TestCreateTradeLeavesSellLimitUnchanged(t *testing.T) {
	t.Setenv("LFC_MAX_BID_INCREASE", "2.0")

	origClients := shr.Clients
	origObByName := shr.ObByName
	t.Cleanup(func() {
		shr.Clients = origClients
		shr.ObByName = origObByName
	})

	shr.Clients = map[string]*shr.TradingAccount{
		"app-1": {AppId: "app-1", Orders: map[string]struct{}{}},
	}
	book := mtg.NewOrderBook("H100_0008", nil)
	shr.ObByName = map[string]*mtg.OrderBook{"H100_0008": book}

	q := &captureEnqueuer{}
	svc := &OrderService{q: q}
	_, err := svc.PlaceOrders(context.Background(), "app-1", []Order{{
		Instrument:  "H100_0008",
		Side:        SELL,
		Type:        LIMIT,
		TimeInForce: GTC,
		Amount:      1,
		Price:       47.625,
	}})
	if err != nil {
		t.Fatalf("PlaceOrders returned error: %v", err)
	}
	if got := q.job.Body.Price().Float64(); got != 47.625 {
		t.Fatalf("expected sell price to remain 47.625, got %.3f", got)
	}
}

func TestReplaceTradeOfIdClipsBuyLimitAgainstSittingPrice(t *testing.T) {
	t.Setenv("LFC_MAX_BID_INCREASE", "2.0")

	origClients := shr.Clients
	origOrderRootBook := shr.OrderRootBook
	origObByType := shr.ObByType
	t.Cleanup(func() {
		shr.Clients = origClients
		shr.OrderRootBook = origOrderRootBook
		shr.ObByType = origObByType
	})

	shr.Clients = map[string]*shr.TradingAccount{
		"app-1": {AppId: "app-1", Orders: map[string]struct{}{"buy-1": {}}},
	}
	book := mtg.NewOrderBook("H100", nil)
	if _, err := book.Process(mtg.NewLimitOrder("other-bid", mtg.Buy, fpdecimal.FromInt(1), fpdecimal.FromInt(5), mtg.GTC, "")); err != nil {
		t.Fatalf("failed seeding lower bid: %v", err)
	}
	if _, err := book.Process(mtg.NewLimitOrder("buy-1", mtg.Buy, fpdecimal.FromInt(1), fpdecimal.FromInt(11), mtg.GTC, "")); err != nil {
		t.Fatalf("failed seeding current order: %v", err)
	}
	shr.ObByType = map[string]*mtg.OrderBook{"H100": book}
	shr.OrderRootBook = map[string]*shr.RootInfo{
		"buy-1": {TAID: "app-1", Side: mtg.Buy, ROB: book},
	}

	q := &captureEnqueuer{}
	svc := &OrderService{q: q}
	_, err := svc.ReplaceOrder(context.Background(), "app-1", "buy-1", []Order{{
		Instrument:  "H100",
		Locality:    ANYWHERE,
		Side:        BUY,
		Type:        LIMIT,
		TimeInForce: GTC,
		Amount:      1,
		Price:       20.0,
	}})
	if err != nil {
		t.Fatalf("ReplaceOrder returned error: %v", err)
	}
	if got := q.job.Body.Price().Float64(); got != 13.0 {
		t.Fatalf("expected clipped replace price 13.0, got %.3f", got)
	}
}
