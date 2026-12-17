package ea

import "encoding/json"

func approxEqual(a, b float64) bool {
	const eps = 1e-9
	if a == b {
		return true
	}
	if a == 0 || b == 0 {
		return false
	}
	if diff := a - b; diff < 0 {
		diff = -diff
	}
	return (a-b < eps && b-a < eps)
}

func mustJSON(v any) []byte {
	b, _ := json.MarshalIndent(v, "", "  ")
	return b
}
