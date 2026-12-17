package ea

import (
	"reflect"
	"testing"
)

// Open orders are repriced in a fixed order, not Go's random map order.
func TestRepriceOrderIsFixed(t *testing.T) {
	e := &EA{orderDetail: map[string]OrderInfo{
		"zz": {Instrument: "A100", Locality: "Anywhere"},
		"aa": {Instrument: "H100", Locality: "Anywhere"},
		"mm": {Instrument: "A100", Locality: "Anywhere"},
		"bb": {Instrument: "A100", Locality: "SameSocket", RelativeTo: "A100_0001"},
	}}
	orders := map[string]struct{}{"zz": {}, "aa": {}, "mm": {}, "bb": {}}
	want := []string{"mm", "zz", "bb", "aa"}
	for i := 0; i < 200; i++ {
		if got := e.repriceOrder(orders); !reflect.DeepEqual(got, want) {
			t.Fatalf("run %d = %v, want %v", i, got, want)
		}
	}
}
