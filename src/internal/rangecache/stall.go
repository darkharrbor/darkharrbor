package rangecache

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Closed-vocabulary, secret-free stall trigger reasons.
const (
	StallReasonLowThroughput = "low_throughput"
	StallReasonReadaheadDry  = "readahead_dry"
)

// ErrStallFallbackUnavailable is returned by StallFallbackOpener when no
// verified cross-lane alternate stream is available for the requested range.
var ErrStallFallbackUnavailable = errors.New("rangecache: verified stall fallback unavailable")

// BitrateProvider is an optional interface a ChunkSource may implement to
// report the streamed media's bitrate in bits per second. Stall detection uses
// it to notice when source delivery stays below the file's bitrate for
// Config.StallWindow. Returning <=0 abstains from throughput checks while
// read-ahead-dry detection still runs.
type BitrateProvider interface {
	BitrateBps() int64
}

// ExactPrefixProvider is an optional interface an ExactSizes()==false source
// (such as NNTP) may implement to report how many leading chunks (0..n-1) have
// exact recorded decoded lengths. That lets Stream determine whether a mid-file
// Range offset is exact before handing off to a hash-proven cross-lane copy.
type ExactPrefixProvider interface {
	ExactPrefixChunks() int
}

// VerifiedRangeStream streams cryptographically verified bytes for an exact
// [start, end] inclusive byte range after at least the opening block has
// already been verified.
type VerifiedRangeStream interface {
	StreamTo(ctx context.Context, w io.Writer) (int64, error)
}

// StallFallbackOpener is an optional interface a ChunkSource may implement to
// open an identical, hash-proven cross-lane byte source for [start, end]
// inclusive once a stream stalls. Implementations must verify at least the
// opening block before returning; returning ErrStallFallbackUnavailable leaves
// the response untouched so the caller stays on the primary/parallel-provider
// chunk loop.
type StallFallbackOpener interface {
	OpenVerifiedFallback(ctx context.Context, start, end int64) (VerifiedRangeStream, error)
}

// StallSignal is a monotonic, goroutine-safe per-stream/session signal that
// notifies in-flight and subsequent ChunkSource.Fetch calls once a playback
// stall has been detected.
type StallSignal struct {
	stalled atomic.Bool
	once    sync.Once
	done    chan struct{}

	mu     sync.Mutex
	reason string
}

// NewStallSignal constructs an untriggered StallSignal.
func NewStallSignal() *StallSignal {
	return &StallSignal{done: make(chan struct{})}
}

// Stalled reports whether a stall has been triggered on this stream/session.
func (s *StallSignal) Stalled() bool {
	if s == nil {
		return false
	}
	return s.stalled.Load()
}

// Done returns a channel closed the first time Trigger fires. Safe on a nil
// receiver (returns nil, which blocks forever in a select).
func (s *StallSignal) Done() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.done
}

// Reason returns the first stall reason recorded, or "" if untriggered.
func (s *StallSignal) Reason() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reason
}

// Trigger marks the signal stalled and closes Done(). Returns true only on the
// first transition from healthy to stalled.
func (s *StallSignal) Trigger(reason string) bool {
	if s == nil {
		return false
	}
	triggered := false
	s.once.Do(func() {
		s.mu.Lock()
		s.reason = reason
		s.mu.Unlock()
		s.stalled.Store(true)
		close(s.done)
		triggered = true
	})
	return triggered
}

type stallSignalContextKey struct{}

// WithStallSignal attaches sig to ctx so ChunkSource.Fetch implementations
// (including coalesced in-flight fetches) can react to a live playback stall.
func WithStallSignal(ctx context.Context, sig *StallSignal) context.Context {
	if ctx == nil || sig == nil {
		return ctx
	}
	return context.WithValue(ctx, stallSignalContextKey{}, sig)
}

// StallSignalFromContext retrieves the active stream's StallSignal, or nil.
func StallSignalFromContext(ctx context.Context) *StallSignal {
	if ctx == nil {
		return nil
	}
	sig, _ := ctx.Value(stallSignalContextKey{}).(*StallSignal)
	return sig
}

type streamBitrateContextKey struct{}

// WithStreamBitrate attaches the streamed file's known bitrate (bits/sec) to
// ctx for per-stream stall detection. Non-positive values are ignored.
func WithStreamBitrate(ctx context.Context, bitrateBps int64) context.Context {
	if ctx == nil || bitrateBps <= 0 {
		return ctx
	}
	return context.WithValue(ctx, streamBitrateContextKey{}, bitrateBps)
}

// StreamBitrateFromContext retrieves the stream bitrate attached via
// WithStreamBitrate, or 0 if unknown.
func StreamBitrateFromContext(ctx context.Context) int64 {
	if ctx == nil {
		return 0
	}
	bps, _ := ctx.Value(streamBitrateContextKey{}).(int64)
	return bps
}

type deliverySample struct {
	at        time.Time
	bytes     int64
	activeDur time.Duration
}

const maxStallDeliverySamples = 512

// StallUnknownBitrateMinBytes is how many bytes a stream must have delivered
// to the client before readahead-dry may declare a stall when the media
// bitrate is unknown (NEXT #9770). Jellyfin library-scan and play-start
// probes read the header and a little of the stream with no bitrate; a dry
// read-ahead on those is not a playback stall.
const StallUnknownBitrateMinBytes = 4 << 20

// streamStallDetector tracks per-stream delivery throughput against bitrate and
// read-ahead buffer exhaustion over a bounded window. All methods are safe for
// concurrent use by the stream write loop and its in-flight stall watchdog.
type streamStallDetector struct {
	mu         sync.Mutex
	window     time.Duration
	bitrateBps int64
	raActive   bool
	signal     *StallSignal
	// dryMinBytes, when >0, holds readahead-dry detection until delivered
	// reaches it (set for unknown-bitrate streams, NEXT #9770).
	dryMinBytes int64
	delivered   int64

	drySince      time.Time
	lowRateSince  time.Time
	inFlightStart time.Time
	samples       []deliverySample
}

func newStreamStallDetector(window time.Duration, bitrateBps int64, raActive bool, signal *StallSignal) *streamStallDetector {
	if window <= 0 || signal == nil {
		return nil
	}
	return &streamStallDetector{
		window:     window,
		bitrateBps: bitrateBps,
		raActive:   raActive,
		signal:     signal,
	}
}

// BeginWait marks the start of an upstream blocking wait (minBuf wait or
// demand-fetch miss) so CheckInFlight can detect stalls in real time before
// the hung call returns.
func (d *streamStallDetector) BeginWait(at time.Time, dry bool) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.inFlightStart.IsZero() {
		d.inFlightStart = at
	}
	if d.raActive && dry && d.drySince.IsZero() {
		d.drySince = at
	}
}

// EndWait clears the in-flight wait marker without recording a completed chunk
// (e.g. when minBuf wait finishes cleanly).
func (d *streamStallDetector) EndWait() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.inFlightStart = time.Time{}
	d.mu.Unlock()
}

// RecordChunk records one delivered chunk and returns (true, reason) if this
// observation transitioned the stream into the stalled state. at is the end
// of the chunk's iteration; clientDur is the part of it spent blocked in the
// client's w.Write; activeDur is the upstream part (excluding clientDur).
// Client time never counts toward a stall: the chunk is judged as of the
// moment its bytes were ready (at - clientDur), and every running stall
// clock (dry, low-rate) is then moved forward by clientDur, so a paused or
// slow player never triggers a false stall however long it blocks.
func (d *streamStallDetector) RecordChunk(at time.Time, bytes int64, activeDur, clientDur time.Duration, hit bool, fromDisk bool, bufRemaining int, hasMore bool) (bool, string) {
	if d == nil {
		return false, ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.inFlightStart = time.Time{}
	if bytes > 0 {
		d.delivered += bytes
	}
	if activeDur < 0 {
		activeDur = 0
	}
	if clientDur < 0 {
		clientDur = 0
	}
	triggered, reason := d.recordChunkLocked(at.Add(-clientDur), bytes, activeDur, hit, fromDisk, bufRemaining, hasMore)
	if clientDur > 0 {
		if !d.drySince.IsZero() {
			d.drySince = d.drySince.Add(clientDur)
		}
		if !d.lowRateSince.IsZero() {
			d.lowRateSince = d.lowRateSince.Add(clientDur)
		}
	}
	return triggered, reason
}

func (d *streamStallDetector) recordChunkLocked(at time.Time, bytes int64, activeDur time.Duration, hit bool, fromDisk bool, bufRemaining int, hasMore bool) (bool, string) {

	if d.raActive {
		switch {
		case fromDisk:
			// Local disk cache hit is not an upstream stall.
			d.drySince = time.Time{}
		case hit && bufRemaining > 0:
			// Read-ahead has healthy buffer ahead of the write head.
			d.drySince = time.Time{}
		case !hit:
			if d.drySince.IsZero() {
				start := at.Add(-activeDur)
				d.drySince = start
			}
			if at.Sub(d.drySince) >= d.window && d.dryArmedLocked() {
				if d.signal.Trigger(StallReasonReadaheadDry) {
					return true, StallReasonReadaheadDry
				}
			}
		case hit && bufRemaining == 0 && !hasMore:
			d.drySince = time.Time{}
		}
	}

	if d.bitrateBps > 0 && bytes > 0 {
		if fromDisk {
			d.lowRateSince = time.Time{}
			d.samples = d.samples[:0]
			return false, ""
		}
		d.samples = append(d.samples, deliverySample{at: at, bytes: bytes, activeDur: activeDur})
		d.pruneLocked(at)

		totalBytes, totalActive := d.windowTotalsLocked()
		if totalActive > 0 {
			bps := float64(totalBytes*8) / totalActive.Seconds()
			if bps < float64(d.bitrateBps) {
				if d.lowRateSince.IsZero() {
					d.lowRateSince = at.Add(-activeDur)
				}
				if at.Sub(d.lowRateSince) >= d.window {
					if d.signal.Trigger(StallReasonLowThroughput) {
						return true, StallReasonLowThroughput
					}
				}
			} else {
				d.lowRateSince = time.Time{}
			}
		} else {
			// Instantaneous delivery (e.g. readahead hit with ~0 activeDur).
			d.lowRateSince = time.Time{}
		}
	}
	return false, ""
}

// CheckInFlight evaluates whether an in-progress wait has now crossed
// StallWindow. Returns (true, reason) only on the transition into stalled.
func (d *streamStallDetector) CheckInFlight(at time.Time) (bool, string) {
	if d == nil || d.signal.Stalled() {
		return false, ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.inFlightStart.IsZero() {
		return false, ""
	}

	if d.raActive && !d.drySince.IsZero() && at.Sub(d.drySince) >= d.window && d.dryArmedLocked() {
		if d.signal.Trigger(StallReasonReadaheadDry) {
			return true, StallReasonReadaheadDry
		}
	}

	if d.bitrateBps > 0 {
		waitDur := at.Sub(d.inFlightStart)
		if waitDur < 0 {
			waitDur = 0
		}
		d.pruneLocked(at)
		totalBytes, totalActive := d.windowTotalsLocked()
		effActive := totalActive + waitDur
		if effActive > 0 {
			bps := float64(totalBytes*8) / effActive.Seconds()
			if bps < float64(d.bitrateBps) {
				if d.lowRateSince.IsZero() {
					d.lowRateSince = d.inFlightStart
				}
				if at.Sub(d.lowRateSince) >= d.window {
					if d.signal.Trigger(StallReasonLowThroughput) {
						return true, StallReasonLowThroughput
					}
				}
			}
		}
	}
	return false, ""
}

// TimeUntilStall returns the shortest remaining duration until an in-flight
// wait would cross StallWindow under either dry-buffer or low-throughput
// detection, or 0 if no timer is needed.
func (d *streamStallDetector) TimeUntilStall(at time.Time) time.Duration {
	if d == nil || d.signal.Stalled() {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.inFlightStart.IsZero() {
		return 0
	}
	var best time.Duration
	consider := func(rem time.Duration) {
		if rem < time.Millisecond {
			rem = time.Millisecond
		}
		if best == 0 || rem < best {
			best = rem
		}
	}
	if d.raActive && !d.drySince.IsZero() && d.dryArmedLocked() {
		consider(d.window - at.Sub(d.drySince))
	}
	if d.bitrateBps > 0 {
		anchor := d.inFlightStart
		if !d.lowRateSince.IsZero() && d.lowRateSince.Before(anchor) {
			anchor = d.lowRateSince
		}
		consider(d.window - at.Sub(anchor))
	}
	return best
}

// dryArmedLocked reports whether readahead-dry may trigger: always for a
// known bitrate, else only once dryMinBytes have reached the client.
func (d *streamStallDetector) dryArmedLocked() bool {
	return d.dryMinBytes <= 0 || d.delivered >= d.dryMinBytes
}

func (d *streamStallDetector) pruneLocked(now time.Time) {
	cutoff := now.Add(-d.window)
	keep := 0
	for _, s := range d.samples {
		if !s.at.Before(cutoff) {
			d.samples[keep] = s
			keep++
		}
	}
	d.samples = d.samples[:keep]
	if len(d.samples) > maxStallDeliverySamples {
		d.samples = d.samples[len(d.samples)-maxStallDeliverySamples:]
	}
}

func (d *streamStallDetector) windowTotalsLocked() (int64, time.Duration) {
	var totalBytes int64
	var totalActive time.Duration
	for _, s := range d.samples {
		totalBytes += s.bytes
		totalActive += s.activeDur
	}
	return totalBytes, totalActive
}

type fallbackResponseWriter struct {
	w       io.Writer
	flusher http.Flusher
	flush   bool
	onWrite func(int)
	// clientErr is the first error from the client writer; a fallback
	// failing on it is not resumable.
	clientErr error
}

func (f *fallbackResponseWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if err != nil && f.clientErr == nil {
		f.clientErr = err
	}
	if n > 0 {
		if f.onWrite != nil {
			f.onWrite(n)
		}
		if f.flush {
			f.flusher.Flush()
		}
	}
	return n, err
}

func (c *Cache) fetchOrOpenFallback(
	ctx context.Context,
	src ChunkSource,
	mode Mode,
	ref ChunkRef,
	stall *StallSignal,
	opener StallFallbackOpener,
	start, end int64,
	abstained *bool,
) ([]byte, bool, VerifiedRangeStream, error) {
	// Fast path: if the chunk is already on disk, serve it immediately
	// without spawning goroutines or consulting the fallback lane. Only a
	// successful disk read short-cuts: a missing or unreadable file (e.g. a
	// concurrent eviction) falls through to the upstream/fallback race
	// below, never to an unraced live fetch (REVIEW #8884).
	if mode == ModeDisk || mode == ModeFull {
		if data, hit, err := c.readDiskEntry(ctx, src, ref, c.payloadKey(src, ref), false); hit {
			return data, err == nil, nil, err
		}
	}

	type chunkRes struct {
		data     []byte
		fromDisk bool
		err      error
	}
	type fbRes struct {
		stream VerifiedRangeStream
		err    error
	}

	chunkCtx, chunkCancel := context.WithCancel(ctx)
	defer chunkCancel()
	chunkCh := make(chan chunkRes, 1)
	go func() {
		d, fd, err := c.getChunkWithOrigin(chunkCtx, src, mode, ref, FetchDemand, false)
		chunkCh <- chunkRes{data: d, fromDisk: fd, err: err}
	}()

	var fbCh chan fbRes
	var fbCancel context.CancelFunc
	startFallback := func() {
		if fbCh != nil {
			return
		}
		var fbCtx context.Context
		fbCtx, fbCancel = context.WithCancel(ctx)
		fbCh = make(chan fbRes, 1)
		go func() {
			vs, err := opener.OpenVerifiedFallback(fbCtx, start, end)
			fbCh <- fbRes{stream: vs, err: err}
		}()
	}
	defer func() {
		if fbCancel != nil {
			fbCancel()
		}
	}()

	if stall.Stalled() {
		startFallback()
	}

	for {
		var stallCh <-chan struct{}
		if fbCh == nil && stall != nil {
			stallCh = stall.Done()
		}
		select {
		case <-ctx.Done():
			return nil, false, nil, ctx.Err()
		case <-stallCh:
			startFallback()
		case res := <-chunkCh:
			if res.err == nil {
				if fbCh != nil {
					select {
					case fb := <-fbCh:
						if errors.Is(fb.err, ErrStallFallbackUnavailable) {
							*abstained = true
						}
					default:
					}
				}
				return res.data, res.fromDisk, nil, nil
			}
			// Primary/parallel fetch failed; if a verified fallback is already
			// racing (or can now be started), let it finish before giving up.
			if fbCh == nil && stall.Stalled() && !*abstained {
				startFallback()
			}
			if fbCh != nil {
				select {
				case <-ctx.Done():
					return nil, false, nil, ctx.Err()
				case fb := <-fbCh:
					if fb.err == nil && fb.stream != nil {
						return nil, false, fb.stream, nil
					}
					if errors.Is(fb.err, ErrStallFallbackUnavailable) {
						*abstained = true
					}
				}
			}
			return nil, false, nil, res.err
		case fb := <-fbCh:
			if fb.err == nil && fb.stream != nil {
				chunkCancel()
				return nil, false, fb.stream, nil
			}
			if errors.Is(fb.err, ErrStallFallbackUnavailable) {
				*abstained = true
			}
			// Fallback abstained or failed; wait solely for the chunk fetch.
			fbCh = nil
			select {
			case <-ctx.Done():
				return nil, false, nil, ctx.Err()
			case res := <-chunkCh:
				return res.data, res.fromDisk, nil, res.err
			}
		}
	}
}
