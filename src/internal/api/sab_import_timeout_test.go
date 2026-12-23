package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/compat"
	"github.com/darkharrbor/darkharrbor/internal/store"
)

func TestSABHistoryStopsOfferingUnacknowledgedCompletedDownload(t *testing.T) {
	s, _, st := newC05TestServer(t)
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	now := start
	st.SetClock(func() time.Time { return now })
	create := func(id string, state store.ItemState) *store.Item {
		t.Helper()
		item := &store.Item{
			ID: id, PublicID: id, SourceType: store.SourceTypeNZB,
			ClientKind: store.ClientKindSAB, Category: "tv", State: state,
			SubmissionKey: id, DisplayName: id, CreatedAt: now, UpdatedAt: now,
		}
		if err := st.CreateItem(ctx, item); err != nil {
			t.Fatal(err)
		}
		return item
	}
	history := func() map[string]compat.SABHistorySlot {
		t.Helper()
		rec := httptest.NewRecorder()
		s.handleSABHistory(rec, httptest.NewRequest(http.MethodGet, "/api?mode=history&cat=tv", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("history status=%d body=%q", rec.Code, rec.Body.String())
		}
		var response compat.SABHistoryResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		result := make(map[string]compat.SABHistorySlot)
		for _, slot := range response.History.Slots {
			result[compat.NormalizeSABNZOID(slot.NzoID)] = slot
		}
		return result
	}
	old := create("rejected-pack", store.StateReady)
	create("consumed", store.StateReady)
	if err := st.MarkDownloadConsumed(ctx, "consumed"); err != nil {
		t.Fatal(err)
	}
	now = start.Add(23 * time.Hour)
	if slot := history()[old.ID]; slot.Status != "Completed" {
		t.Fatalf("before deadline status=%q", slot.Status)
	}
	// A later metadata/stream update must not renew the time allowed for import.
	old.UpdatedAt = now
	if err := st.UpdateItem(ctx, old); err != nil {
		t.Fatal(err)
	}
	create("fresh", store.StateReady)
	create("downloading", store.StateResolving)
	create("removed-old", store.StateRemoved)
	now = start.Add(24 * time.Hour)
	create("removed-recent", store.StateRemoved)
	for range 3 {
		slots := history()
		if slot := slots[old.ID]; slot.Status != "Failed" || slot.FailMessage == "" {
			t.Fatalf("expired pack still offered for import: %+v", slot)
		}
		if slots["fresh"].Status != "Completed" || slots["consumed"].Status != "Completed" {
			t.Fatalf("fresh or consumed download incorrectly failed: %+v", slots)
		}
		if _, ok := slots["downloading"]; ok {
			t.Fatal("active download appeared in history")
		}
		if _, ok := slots["removed-old"]; ok {
			t.Fatal("removed download still exposed beyond history tail")
		}
		if slots["removed-recent"].Status != "Completed" {
			t.Fatal("recent removal lost its history acknowledgement window")
		}
	}
	// A rejected season pack may have partly imported. Preserve playback state,
	// and honor the Arr's failed-download history removal to converge the loop.
	rec := httptest.NewRecorder()
	s.handleSABDeleteFromHistory(rec, httptest.NewRequest(http.MethodGet, "/api?value="+compat.SABNZOID(old.PublicID), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status=%d", rec.Code)
	}
	if _, ok := history()[old.ID]; ok {
		t.Fatal("acknowledged failed download reappeared in history")
	}
	persisted, err := st.GetItemByID(ctx, old.ID)
	if err != nil || persisted.State != store.StateReady {
		t.Fatalf("playback state changed: item=%+v err=%v", persisted, err)
	}
}
