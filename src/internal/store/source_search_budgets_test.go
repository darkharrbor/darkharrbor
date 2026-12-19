package store

import (
	"testing"
	"time"
)

func TestSourceSearchBudget(t *testing.T) {
	s := newIdentityAuditTestStore(t)
	ctx := t.Context()
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	reserve := func(id, limit int, at time.Time, want bool, wantWait bool) {
		t.Helper()
		ok, wait, err := s.ReserveSourceSearch(ctx, id, limit, at)
		if err != nil || ok != want || (wait > 0) != wantWait {
			t.Fatalf("reserve(%d, %d, %s) = %v, %s, %v", id, limit, at, ok, wait, err)
		}
	}
	reserve(1, 2, now, true, false)
	reserve(1, 2, now, false, true)
	reserve(1, 2, now.Add(2*time.Second), true, false)
	reserve(1, 2, now.Add(time.Hour), false, false)
	reserve(2, 0, now, true, false)
	reserve(2, 0, now.Add(2*time.Second), true, false)
	reserve(1, 2, now.Add(24*time.Hour), true, false)

	at := now
	for i := 0; i < 3; i++ {
		reserve(3, 0, at, true, false)
		if err := s.FinishSourceSearch(ctx, 3, at, true, true); err != nil {
			t.Fatal(err)
		}
		reserve(3, 0, at.Add(time.Second), false, false)
		at = at.Add(2 * time.Minute)
	}
	reserve(3, 0, at, false, false)
	at = at.Add(time.Hour)
	reserve(3, 0, at, true, false)
	if err := s.FinishSourceSearch(ctx, 3, at, false, false); err != nil {
		t.Fatal(err)
	}
	reserve(3, 0, at.Add(time.Second), false, true)
	var count, failures int
	if err := s.db.QueryRowContext(ctx, "SELECT searches, failures FROM source_search_budgets WHERE source_id = 3").Scan(&count, &failures); err != nil || count != 4 || failures != 0 {
		t.Fatalf("stored count=%d failures=%d err=%v", count, failures, err)
	}
}
