package store

import (
	"context"
	"time"
)

// ReserveSourceSearch atomically charges a search before sending it upstream.
// Zero dailyLimit counts searches without imposing a daily cap.
func (s *Store) ReserveSourceSearch(ctx context.Context, id, dailyLimit int, now time.Time) (bool, time.Duration, error) {
	day := now.UTC().Format("2006-01-02")
	result, err := s.execWrite(ctx, `
		INSERT INTO source_search_budgets(source_id, day, searches, next_allowed)
		VALUES (?, ?, 1, ?)
		ON CONFLICT(source_id) DO UPDATE SET
			searches = CASE WHEN day = excluded.day THEN searches + 1 ELSE 1 END,
			day = excluded.day, next_allowed = excluded.next_allowed
		WHERE next_allowed <= ? AND (? = 0 OR day <> excluded.day OR searches < ?)`,
		id, day, now.Add(2*time.Second).UnixMilli(), now.UnixMilli(), dailyLimit, dailyLimit)
	if err != nil {
		return false, 0, err
	}
	count, err := result.RowsAffected()
	if err != nil || count == 1 {
		return count == 1, 0, err
	}
	var storedDay string
	var searches, failures int
	var next int64
	err = s.db.QueryRowContext(ctx, "SELECT day, searches, failures, next_allowed FROM source_search_budgets WHERE source_id = ?", id).
		Scan(&storedDay, &searches, &failures, &next)
	if err != nil {
		return false, 0, err
	}
	// Wait for the brief politeness interval; skip quotas and open circuits.
	if failures == 0 && (dailyLimit == 0 || storedDay != day || searches < dailyLimit) {
		wait := time.UnixMilli(next).Sub(now)
		if wait <= 0 {
			wait = time.Millisecond
		}
		return false, wait, nil
	}
	return false, 0, nil
}

// FinishSourceSearch resets consecutive failures on success and opens the
// circuit for an hour after three failures. Rate limits get at least a minute.
func (s *Store) FinishSourceSearch(ctx context.Context, id int, now time.Time, failed, limited bool) error {
	if !failed {
		_, err := s.execWrite(ctx, "UPDATE source_search_budgets SET failures = 0 WHERE source_id = ?", id)
		return err
	}
	delay := int64(2000)
	if limited {
		delay = 60000
	}
	_, err := s.execWrite(ctx, `
		UPDATE source_search_budgets SET
			failures = MIN(failures + 1, 3),
			next_allowed = MAX(next_allowed, ? + CASE
				WHEN failures >= 2 THEN 3600000
				ELSE ? * (1 << failures) END)
		WHERE source_id = ?`, now.UnixMilli(), delay, id)
	return err
}
