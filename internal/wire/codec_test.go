package wire

import (
	"math"
	"strings"
	"testing"

	"github.com/nightridefm/localsync/internal/catalog"
)

func TestParseTimestamp(t *testing.T) {
	cases := map[string]int64{
		"1970-01-01 00:00:00":           0,
		"1970-01-01 00:00:00.5+00":      500_000,
		"2026-03-01 12:34:56.789123+00": 1772368496789123,
		"1999-12-31 23:59:59.999+02":    946677599999000,
		"1970-01-01 01:00:00+01:00":     0,
		"infinity":                      math.MaxInt64,
		"-infinity":                     math.MinInt64,
		"0001-01-01 00:00:00":           -62135596800000000,
		"0001-12-31 23:59:59.5+00 BC":   -62135596800500000,
		"4713-01-01 00:00:00 BC":        -210863520000000000,
		"10000-01-01 00:00:00+00":       253402300800000000,
		"294247-01-10 04:00:54.775806":  math.MaxInt64 - 1,
		"294247-01-10 04:00:54.775809":  math.MinInt64 + 1, // wraps
	}
	for in, want := range cases {
		got, err := ParseTimestamp([]byte(in))
		if err != nil || got != want {
			t.Errorf("%s: %d %v, want %d", in, got, err, want)
		}
	}
}

func TestAppendValueRejects(t *testing.T) {
	for k, v := range map[catalog.Kind]string{
		catalog.Int: "SECRET", catalog.Float: "SECRET", catalog.Bool: "true", catalog.UUID: "SECRET", catalog.Timestamp: "SECRET-01-01 00:00:00",
	} {
		_, err := AppendValue(nil, Column{Name: "c", Kind: k}, []byte(v))
		if err == nil || !strings.Contains(err.Error(), "column c") || strings.Contains(err.Error(), v+" ") || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: %v", k, err)
		}
	}
}

func TestArrayJSON(t *testing.T) {
	cases := []struct {
		in   string
		elem catalog.Kind
		want string
	}{
		{`{a,"b c",1,"NULL",NULL,"q\"uote","comma,inside"}`, catalog.Text, `["a","b c","1","NULL",null,"q\"uote","comma,inside"]`},
		{`{1,2,3}`, catalog.Int, `[1,2,3]`},
		{`{}`, catalog.Int, `[]`},
		{`{t,f}`, catalog.Bool, `[true,false]`},
	}
	for _, c := range cases {
		got, ok := ArrayJSON(c.in, c.elem)
		if !ok || got != c.want {
			t.Errorf("%s: %s %v want %s", c.in, got, ok, c.want)
		}
	}
	if _, ok := ArrayJSON(`{{1,2},{3,4}}`, catalog.Int); ok {
		t.Error("multidimensional arrays are not converted")
	}
}

func TestRowRoundTripShape(t *testing.T) {
	p := Projection{
		Cols: []Column{{Name: "id", Kind: catalog.UUID}, {Name: "n", Kind: catalog.Int}, {Name: "s", Kind: catalog.Text}},
		Src:  []int{0, 1, 2},
		PK:   []int{0},
	}
	row := [][]byte{[]byte("0d1c2b3a-0000-4000-8000-00000000abcd"), nil, []byte("hi")}
	b, err := p.AppendRow(nil, row)
	if err != nil {
		t.Fatal(err)
	}
	// bitmap (n NULL) + 16 uuid bytes + len + "hi"
	if b[0] != 0b010 || len(b) != 1+16+1+2 {
		t.Errorf("row bytes %x", b)
	}
	if Hash(b) == Hash(append([]byte{}, b[:len(b)-1]...)) {
		t.Error("hash ignores bytes")
	}
}
