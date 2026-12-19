package nntp

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/darkharrbor/darkharrbor/internal/ladder"
	"github.com/darkharrbor/darkharrbor/internal/outcome"
	"github.com/darkharrbor/darkharrbor/internal/rangecache"
)

type nntpRaceResult struct {
	pool      *Pool
	data      []byte
	fileTotal int64
	err       error
}

// fetchArticleStallAware fetches one segment across multiple eligible NNTP
// provider pools with stall-triggered parallel failover:
//
//   - When stall is already active, every eligible provider races in parallel
//     and the first verified decoded copy wins, cancelling slower losers.
//   - When stall is not yet active, only eligible[0] runs (zero extra load on
//     failover providers during healthy playback). If stall triggers while
//     eligible[0] is still in flight, eligible[1:] are immediately launched in
//     parallel against the same outstanding segment so whichever finishes first
//     delivers the bytes.
//
// Health accounting matches recordFailoverHealth: cancelled losers are never
// penalized as connectivity failures, permanent-here missing-article answers
// prove reachability, and transient errors count toward backoff.
func fetchArticleStallAware(
	ctx context.Context,
	stall *rangecache.StallSignal,
	primary *Pool,
	eligible []*Pool,
	log *slog.Logger,
	op string,
	segNumber int,
	messageID string,
	postedAt int64,
	verifyCRC bool,
	consume func([]byte, int64) error,
) error {
	raceCtx, raceCancel := context.WithCancel(ctx)
	defer raceCancel()

	resCh := make(chan nntpRaceResult, len(eligible))
	launched := 0
	launch := func(p *Pool) {
		launched++
		go func(target *Pool) {
			var localData []byte
			var localTotal int64
			err := fetchArticleFromPoolTotal(raceCtx, target, log, op, segNumber, messageID, verifyCRC, func(decoded []byte, fileTotal int64) error {
				localData = decoded
				localTotal = fileTotal
				return nil
			})
			resCh <- nntpRaceResult{
				pool:      target,
				data:      localData,
				fileTotal: localTotal,
				err:       err,
			}
		}(p)
	}

	recordOutcomeHealth := func(p *Pool, err error) {
		if primary == nil || primary.health == nil || p == nil {
			return
		}
		if err == nil {
			primary.health.RecordSuccessAt(p.providerName, postedAt)
			return
		}
		// Never penalize a racer that only stopped because another racer won
		// or the caller cancelled.
		if raceCtx.Err() != nil {
			return
		}
		switch outcome.Classify(err) {
		case outcome.ClassPermanentHere:
			primary.health.RecordSuccessAt(p.providerName, postedAt)
		case outcome.ClassAccountLevel:
		default:
			primary.health.RecordFailure(p.providerName)
		}
	}

	finishWinner := func(res nntpRaceResult, parallel bool) error {
		raceCancel()
		recordOutcomeHealth(res.pool, nil)
		policy := "preference"
		if parallel {
			policy = "stall_parallel"
		}
		if log != nil {
			if primary.health != nil && primary.health.firstSuccessfulRoute(res.pool.providerName, policy) {
				log.Info("nntp: provider route active",
					"event", "nntp_provider_route_active",
					"provider", res.pool.providerName,
					"policy", policy)
			}
			log.Debug("nntp: segment provider succeeded",
				"event", "nntp_provider_succeeded",
				"provider", res.pool.providerName,
				"policy", policy)
		}
		if consume != nil {
			if cerr := consume(res.data, res.fileTotal); cerr != nil {
				return outcome.Transient(cerr)
			}
		}
		return nil
	}

	parallelActive := false
	nextIdx := 0
	if stall.Stalled() {
		parallelActive = true
		for _, c := range eligible {
			launch(c)
		}
		nextIdx = len(eligible)
	} else {
		launch(eligible[0])
		nextIdx = 1
	}

	pending := launched
	var lastErr error
	for pending > 0 {
		var stallCh <-chan struct{}
		if !parallelActive && nextIdx < len(eligible) {
			stallCh = stall.Done()
		}
		select {
		case <-ctx.Done():
			raceCancel()
			return ctx.Err()
		case <-stallCh:
			parallelActive = true
			for nextIdx < len(eligible) {
				launch(eligible[nextIdx])
				nextIdx++
				pending++
			}
		case res := <-resCh:
			pending--
			if res.err == nil {
				return finishWinner(res, parallelActive)
			}
			// A racer that failed because the caller went away (client
			// disconnect) is cancellation, not exhaustion: return ctx.Err()
			// unchanged as the ladder path does, never launch further
			// providers on a dead context, and never report a final rung.
			if err := ctx.Err(); err != nil {
				return err
			}
			recordOutcomeHealth(res.pool, res.err)
			lastErr = res.err
			// If we were still in sequential mode and this candidate failed,
			// advance to the next candidate (or race all remaining if a stall
			// triggered in the meantime).
			if pending == 0 && nextIdx < len(eligible) {
				if stall.Stalled() {
					parallelActive = true
					for nextIdx < len(eligible) {
						launch(eligible[nextIdx])
						nextIdx++
						pending++
					}
				} else {
					launch(eligible[nextIdx])
					nextIdx++
					pending++
				}
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if lastErr != nil {
		finalErr := fmt.Errorf("%w: %w", lastErr, ladder.ErrExhausted)
		primary.reportFinalRung(ctx, op, segNumber, finalErr, false)
		return finalErr
	}
	finalErr := outcome.Transient(
		fmt.Errorf("nntp: %s: segment %d: %w", op, segNumber, ladder.ErrExhausted))
	primary.reportFinalRung(ctx, op, segNumber, finalErr, false)
	return finalErr
}
