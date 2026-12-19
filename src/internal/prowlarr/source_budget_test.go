package prowlarr

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"
)

type budgetSpy struct {
	mu     sync.Mutex
	count  map[int]int
	limits map[int]int
}

func (b *budgetSpy) ReserveSourceSearch(_ context.Context, id, limit int, _ time.Time) (bool, time.Duration, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.limits[id] = limit
	if limit > 0 && b.count[id] >= limit {
		return false, 0, nil
	}
	b.count[id]++
	return true, 0, nil
}

func (b *budgetSpy) FinishSourceSearch(context.Context, int, time.Time, bool, bool) error {
	return nil
}

func TestBudgetSharedAcrossMediaFamilies(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/indexer" {
			fmt.Fprint(w, `[{"id":1,"name":"limited"},{"id":2,"name":"DrunkenSlug"}]`)
			return
		}
		ids := r.URL.Query()["indexerIds"]
		if len(ids) != 1 {
			t.Errorf("expected independent source request, got %v", ids)
			w.WriteHeader(400)
			return
		}
		fmt.Fprintf(w, `[{"title":"release","indexerId":%s}]`, ids[0])
	}))
	defer origin.Close()
	client := New(origin.URL, "test", "", time.Second, nil)
	budget := &budgetSpy{count: map[int]int{}, limits: map[int]int{}}
	client.SetSourceBudget(budget, map[int]int{1: 2, 2: 1})
	for i, cat := range []int{2000, 5000, 3000, 7000} {
		releases, err := client.Search(t.Context(), SearchParams{Query: "title", IndexerIDs: []int{1, 2}, Categories: []int{cat}})
		want := 2
		if i >= 2 {
			want = 1
		}
		if err != nil || len(releases) != want {
			t.Fatalf("search %d = %v, %v", cat, releases, err)
		}
	}
	if !reflect.DeepEqual(budget.count, map[int]int{1: 2, 2: 4}) || budget.limits[2] != 0 {
		t.Fatalf("source counts = %v, limits=%v", budget.count, budget.limits)
	}
}
