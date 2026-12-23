package engine

import "testing"

// A unit waiting for its query keeps a bounded list, whatever is written
// meanwhile, and the list still says from where the unit is unknown and
// through where it must be asked again.
func TestPendingIsBounded(t *testing.T) {
	u := &Unit{state: ready}
	for lsn := uint64(10); lsn < 10_000; lsn++ {
		u.addRestriction(restriction{lsn: lsn, sql: "r.id = 1"})
	}
	if len(u.pending) != maxPending {
		t.Fatalf("%d pending, want %d", len(u.pending), maxPending)
	}
	last := u.pending[len(u.pending)-1]
	if u.pending[0].lsn != 10 || !last.full || last.lsn != 10+maxPending-1 || last.end() != 9_999 {
		t.Fatalf("first %+v, last %+v", u.pending[0], last)
	}
	// More of the last transaction adds nothing.
	u.addRestriction(restriction{lsn: 9_999, sql: "r.id = 2"})
	if len(u.pending) != maxPending || u.pending[len(u.pending)-1].end() != 9_999 {
		t.Fatalf("after a repeat: %d pending, last %+v", len(u.pending), u.pending[len(u.pending)-1])
	}

	// A result inside what the last one stands for leaves the rest of it.
	u.resolved(5_000)
	if len(u.pending) != 1 || u.pending[0].lsn != 5_001 || u.pending[0].end() != 9_999 || !u.pending[0].full {
		t.Fatalf("after a result at 5000: %+v", u.pending)
	}
	if got := u.known(20_000); got != 5_000 {
		t.Fatalf("known through %d, want 5000", got)
	}
	u.resolved(9_998)
	if len(u.pending) != 1 || u.pending[0].lsn != 9_999 {
		t.Fatalf("after a result at 9998: %+v", u.pending)
	}
	u.resolved(9_999)
	if len(u.pending) != 0 {
		t.Fatalf("after a result at 9999: %+v", u.pending)
	}
}

func TestResolvedBelowTheCap(t *testing.T) {
	u := &Unit{}
	for _, lsn := range []uint64{10, 20, 30} {
		u.addRestriction(restriction{lsn: lsn, sql: "r.id = 1"})
	}
	u.resolved(20)
	if len(u.pending) != 1 || u.pending[0].lsn != 30 || u.pending[0].full {
		t.Fatalf("%+v", u.pending)
	}
}

func TestSpill(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending []restriction
		want    restriction
	}{
		{"nothing pending: from the first buffered change", nil, restriction{lsn: 100, through: 500, full: true}},
		{"pending: the last one stands for them", []restriction{{lsn: 90, sql: "r.id = 1"}}, restriction{lsn: 90, through: 500, full: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := &Unit{pending: tc.pending}
			for lsn := uint64(100); lsn < 100+maxBuffered; lsn++ {
				u.buffered = append(u.buffered, change{lsn: lsn})
			}
			u.spill(500)
			if u.buffered != nil || len(u.pending) != 1 {
				t.Fatalf("buffered %d, pending %+v", len(u.buffered), u.pending)
			}
			got := u.pending[0]
			if got.lsn != tc.want.lsn || got.through != tc.want.through || !got.full || got.sql != "" {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A deleted row is known only by its key. A change to a subquery's table may
// have asked for the same row already, in the same words.
func TestSameRestrictionKeepsDeletedKeys(t *testing.T) {
	u := &Unit{state: ready}
	u.addRestriction(restriction{lsn: 5, sql: "r.id IN ('1')"})
	u.addRestriction(restriction{lsn: 5, sql: "r.id IN ('1')", pks: []string{"k"}})
	if len(u.pending) != 1 || len(u.pending[0].pks) != 1 || u.pending[0].pks[0] != "k" {
		t.Fatalf("pending %+v", u.pending)
	}
}
