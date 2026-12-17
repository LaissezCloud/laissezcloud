package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
)

// MarketService answers questions about the cluster and its order books.
type MarketService struct {
}

// NewMarketService returns the market service.
func NewMarketService() *MarketService {
	return &MarketService{}
}

// ListNodes lists every node of the cluster with its type and position.
func (s *MarketService) ListNodes(ctx context.Context) (Result, error) {
	type InstrInfo struct {
		Name string `json:"NodeName"`
		Type string `json:"Type"`
		Geo  int    `json:"Geo"`
		Row  int    `json:"Row"`
		Rack int    `json:"Rack"`
		Slot int    `json:"Slot"`
	}
	shr.NodeMu.RLock()
	var ilist = make([]InstrInfo, 0, len(shr.NodeMap))
	for name, v := range shr.NodeMap {
		ilist = append(ilist, InstrInfo{
			Name: name,
			Type: v.Type,
			Geo:  v.Geo,
			Row:  v.Row,
			Rack: v.Rack,
			Slot: v.Slot,
		})
	}
	shr.NodeMu.RUnlock()
	return reply(http.StatusOK, ilist), nil
}

// BookDepth returns the price levels of one book (a node, or a type within a
// locality scope).
func (s *MarketService) BookDepth(ctx context.Context, bookName string, req GetOrderBookRequest) (Result, error) {
	//orderIDs := make([]string, 0, len(ctrs))

	var ok bool
	var relN shr.Node
	var ob *mtg.OrderBook
	type BookMap struct {
		Name string
		Map  *map[string]*mtg.OrderBook
	}

	// --------------------------
	// Find Correct Order Book
	// --------------------------

	var bookIdx string
	var bookMap BookMap
	if req.Locality != ANYWHERE && req.Locality != "" {
		relN, ok = shr.LookupNode(req.RelTo)
		if !ok {
			return reply(http.StatusBadRequest, nil), errors.New("Could not find RelNode " + req.RelTo)
		}
	}
	switch req.Locality {
	case ANYWHERE:
		bookIdx = bookName
		bookMap = BookMap{"ObByType", &shr.ObByType}
	case SCALE_OUT:
		bookIdx = bookName +
			"|so=" + strconv.Itoa(relN.ScaleOut)
		bookMap = BookMap{"ObByTypeSO", &shr.ObByTypeSO}
	case SCALE_UP:
		bookIdx = bookName +
			"|so=" + strconv.Itoa(relN.ScaleOut) +
			"|su=" + strconv.Itoa(relN.ScaleUp)
		bookMap = BookMap{"ObByTypeSOSU", &shr.ObByTypeSOSU}
	case SAME_SOCKET:
		bookIdx = bookName +
			"|so=" + strconv.Itoa(relN.ScaleOut) +
			"|su=" + strconv.Itoa(relN.ScaleUp) +
			"|sock=" + strconv.Itoa(relN.Socket)
		bookMap = BookMap{"ObByTypeSOSUSock", &shr.ObByTypeSOSUSock}
	case SAME_NUMA:
		bookIdx = bookName +
			"|so=" + strconv.Itoa(relN.ScaleOut) +
			"|su=" + strconv.Itoa(relN.ScaleUp) +
			"|sock=" + strconv.Itoa(relN.Socket) +
			"|numa=" + strconv.Itoa(relN.NUMA)
		bookMap = BookMap{"ObByTypeSOSUSockNUMA", &shr.ObByTypeSOSUSockNUMA}
	case "":
		bookIdx = bookName
		bookMap = BookMap{"ObByName", &shr.ObByName}
	default:
		return reply(http.StatusBadRequest, nil), errors.New("Unknown Locality: " + string(req.Locality))
	} // switch req.Locality

	ob, ok = (*bookMap.Map)[bookIdx]
	if !ok {
		return reply(http.StatusBadRequest, nil), errors.New("Could not find " + bookMap.Name + ": " + bookIdx)
	}

	return reply(http.StatusOK, ob.Depth()), nil
}
