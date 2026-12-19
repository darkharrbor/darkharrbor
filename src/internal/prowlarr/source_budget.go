package prowlarr

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/outcome"
)

type SourceBudget interface {
	ReserveSourceSearch(context.Context, int, int, time.Time) (bool, time.Duration, error)
	FinishSourceSearch(context.Context, int, time.Time, bool, bool) error
}

// SetSourceBudget configures the shared source budget before serving requests.
// Unconfigured tiers have an unlimited count, including DrunkenSlug.
func (c *Client) SetSourceBudget(budget SourceBudget, limits map[int]int) {
	c.budget, c.limits = budget, limits
}

func (c *Client) budgetedSearch(ctx context.Context, p SearchParams) ([]Release, error) {
	if len(p.IndexerIDs) == 0 {
		return nil, errors.New("prowlarr: budgeted search requires explicit indexers")
	}
	indexers, err := c.indexers(ctx)
	if err != nil {
		return nil, outcome.Transient(err)
	}
	unlimited := map[int]bool{}
	names := map[int]string{}
	for _, ix := range indexers {
		names[ix.ID] = ix.Name
		if strings.EqualFold(strings.TrimSpace(ix.Name), "DrunkenSlug") {
			unlimited[ix.ID] = true
		}
	}
	type result struct {
		releases []Release
		err      error
	}
	results := make([]result, len(p.IndexerIDs))
	var wg sync.WaitGroup
	seen := map[int]bool{}
	for i, id := range p.IndexerIDs {
		if seen[id] {
			continue
		}
		seen[id] = true
		wg.Add(1)
		go func(i, id int) {
			defer wg.Done()
			// Only one outstanding call per source in this process.
			gate, _ := c.sourceGates.LoadOrStore(id, make(chan struct{}, 1))
			lock := gate.(chan struct{})
			select {
			case lock <- struct{}{}:
				defer func() { <-lock }()
			case <-ctx.Done():
				results[i].err = ctx.Err()
				return
			}
			limit := c.limits[id]
			if unlimited[id] {
				limit = 0
			}
			for {
				ok, wait, err := c.budget.ReserveSourceSearch(ctx, id, limit, time.Now())
				if err != nil {
					results[i].err = outcome.Transient(err)
					return
				}
				if ok {
					break
				}
				if wait == 0 {
					results[i].err = outcome.AccountLevel(fmt.Errorf("prowlarr source %d budget or cooldown", id))
					return
				}
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					results[i].err = ctx.Err()
					return
				}
			}
			params := p
			params.IndexerIDs = []int{id}
			releases, searchErr := c.search(ctx, params)
			for j := range releases {
				if releases[j].Indexer == "" {
					releases[j].Indexer = names[id]
				}
			}
			// A cancelled client request still consumes its reserved search, but
			// does not constitute a source failure.
			if ctx.Err() != nil {
				results[i].err = ctx.Err()
				return
			}
			finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			err = c.budget.FinishSourceSearch(finishCtx, id, time.Now(), searchErr != nil, outcome.Classify(searchErr) == outcome.ClassAccountLevel)
			results[i] = result{releases, errors.Join(searchErr, err)}
		}(i, id)
	}
	wg.Wait()
	var releases []Release
	var failure error
	for _, r := range results {
		if r.err != nil {
			failure = r.err
		}
	}
	for row := 0; ; row++ {
		added := false
		for _, r := range results {
			if row < len(r.releases) {
				releases = append(releases, r.releases[row])
				added = true
			}
		}
		if !added || (p.Limit > 0 && len(releases) >= p.Limit) {
			break
		}
	}
	// Do not report a true empty search when one source was unavailable.
	if len(releases) == 0 && failure != nil {
		return nil, failure
	}
	if p.Limit > 0 && len(releases) > p.Limit {
		releases = releases[:p.Limit]
	}
	return releases, nil
}
