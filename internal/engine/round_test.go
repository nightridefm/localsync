package engine

import (
	"slices"
	"strings"
	"testing"
)

func TestRoundOrder(t *testing.T) {
	for _, tc := range []struct {
		name string
		// One letter per candidate: the principal its unit was created for.
		by string
		// The same candidates, as letter and position among its principal's.
		want string
	}{
		{"one principal: as queued", "aaa", "a0 a1 a2"},
		{"principals take turns", "aaabbb", "a0 b0 a1 b1 a2 b2"},
		{"the least queued first, and done first", "aaaaabcc", "b0 c0 a0 c1 a1 a2 a3 a4"},
		{"queued order among equals", "baba", "b0 a0 b1 a1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			by := strings.Split(tc.by, "")
			nth := make([]int, len(by))
			seen := map[string]int{}
			for i, sub := range by {
				nth[i] = seen[sub]
				seen[sub]++
			}
			var got []string
			for _, i := range roundOrder(by) {
				got = append(got, by[i]+string(rune('0'+nth[i])))
			}
			if want := strings.Fields(tc.want); !slices.Equal(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
	}
}
