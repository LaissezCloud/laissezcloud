package matchingo

import "testing"

// FromFloat truncates to thousandths (review of 23de3dc): 1.0059 -> 1.005,
// and even 1.005 -> 1.004.
func TestFromFloatTruncates(t *testing.T) {
	for _, c := range []struct {
		in   float64
		want string
	}{{1.0059, "1.005"}, {0.6935, "0.693"}, {1.005, "1.004"}} {
		if got := FromFloat(c.in).String(); got != c.want {
			t.Errorf("FromFloat(%v) = %s, want %s", c.in, got, c.want)
		}
	}
}

// The tenants' EA sends a LIMIT price as the middle of its level,
// (k+0.5)/1000 (ea.marketPrice), and keys its own bids on k. This checks that
// the market stores every such price at level k.
func TestMidLevelPriceIsStoredAtItsLevel(t *testing.T) {
	for k := int64(0); k < 200000; k++ {
		if got := FromFloat((float64(k) + 0.5) / 1000).Scaled(); got != k {
			t.Fatalf("FromFloat((%d+0.5)/1000) stored at %d", k, got)
		}
	}
}
