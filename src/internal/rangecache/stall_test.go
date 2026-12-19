package rangecache

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStallDetector_LowThroughputTriggersAfterWindow(t *testing.T) {
	sig := NewStallSignal()
	// 80 Mbit/s file bitrate, 3s stall window.
	d := newStreamStallDetector(3*time.Second, 80_000_000, false, sig)
	t0 := time.Date(2026, 12, 18, 20, 0, 0, 0, time.UTC)

	// 1 MB in 1s = 8 Mbit/s (< 80 Mbit/s), but only 1s elapsed -> not stalled yet.
	if triggered, _ := d.RecordChunk(t0.Add(1*time.Second), 1_000_000, 1*time.Second, 0, false, false, 0, true); triggered {
		t.Fatal("should not trigger before StallWindow elapses")
	}
	if sig.Stalled() {
		t.Fatal("signal should not be stalled at 1s")
	}

	// Second 1 MB in 1s -> 2s elapsed, still < 3s.
	if triggered, _ := d.RecordChunk(t0.Add(2*time.Second), 1_000_000, 1*time.Second, 0, false, false, 0, true); triggered {
		t.Fatal("should not trigger at 2s")
	}

	// Third 1 MB in 1s -> 3s elapsed below bitrate -> triggers low_throughput.
	triggered, reason := d.RecordChunk(t0.Add(3*time.Second), 1_000_000, 1*time.Second, 0, false, false, 0, true)
	if !triggered || reason != StallReasonLowThroughput {
		t.Fatalf("triggered=%v reason=%q, want true/%q", triggered, reason, StallReasonLowThroughput)
	}
	if !sig.Stalled() || sig.Reason() != StallReasonLowThroughput {
		t.Fatalf("signal stalled=%v reason=%q", sig.Stalled(), sig.Reason())
	}
	select {
	case <-sig.Done():
	default:
		t.Fatal("signal Done() channel was not closed on trigger")
	}
}

func TestStallDetector_PausedClientWriteDoesNotFalseTrigger(t *testing.T) {
	sig := NewStallSignal()
	d := newStreamStallDetector(3*time.Second, 80_000_000, true, sig)
	t0 := time.Date(2026, 12, 18, 20, 0, 0, 0, time.UTC)

	// Player pauses 1s per chunk inside w.Write, but active fetch time is only 10ms
	// for 1 MB (800 Mbit/s >> 80 Mbit/s), and readahead buffer has chunks ahead.
	for i := 1; i <= 6; i++ {
		if triggered, reason := d.RecordChunk(t0.Add(time.Duration(i)*time.Second), 1_000_000, 10*time.Millisecond, 0, true, false, 4, true); triggered {
			t.Fatalf("unexpected false stall at step %d: %s", i, reason)
		}
	}
	if sig.Stalled() {
		t.Fatal("paused player with fast source must not trigger stall")
	}
}

func TestStallDetector_DiskHitResetsDryAndThroughputState(t *testing.T) {
	sig := NewStallSignal()
	d := newStreamStallDetector(3*time.Second, 80_000_000, true, sig)
	t0 := time.Date(2026, 12, 18, 20, 0, 0, 0, time.UTC)

	// Two seconds of dry misses, then a fast local disk hit resets the window.
	d.RecordChunk(t0.Add(2*time.Second), 500_000, 2*time.Second, 0, false, false, 0, true)
	d.RecordChunk(t0.Add(2100*time.Millisecond), 500_000, 1*time.Millisecond, 0, false, true, 0, true)
	// Another 2 seconds of misses should still be < 3s since the reset.
	if triggered, reason := d.RecordChunk(t0.Add(4100*time.Millisecond), 500_000, 2*time.Second, 0, false, false, 0, true); triggered {
		t.Fatalf("unexpected stall after disk hit reset: %s", reason)
	}
}

func TestStallDetector_ReadaheadDryTriggersWithoutBitrate(t *testing.T) {
	sig := NewStallSignal()
	// Unknown bitrate (0): throughput check abstains, readahead-dry still works.
	d := newStreamStallDetector(3*time.Second, 0, true, sig)
	t0 := time.Date(2026, 12, 18, 20, 0, 0, 0, time.UTC)

	d.RecordChunk(t0.Add(1*time.Second), 500_000, 1*time.Second, 0, false, false, 0, true)
	if sig.Stalled() {
		t.Fatal("should not trigger at 1s")
	}
	// A healthy readahead hit with buffer ahead clears drySince.
	d.RecordChunk(t0.Add(2*time.Second), 500_000, 1*time.Millisecond, 0, true, false, 3, true)
	// Now sustain misses for 3s.
	d.BeginWait(t0.Add(2500*time.Millisecond), true)
	if triggered, _ := d.CheckInFlight(t0.Add(4 * time.Second)); triggered {
		t.Fatal("should not trigger at 1.5s dry")
	}
	triggered, reason := d.CheckInFlight(t0.Add(5500 * time.Millisecond))
	if !triggered || reason != StallReasonReadaheadDry {
		t.Fatalf("triggered=%v reason=%q, want true/%q", triggered, reason, StallReasonReadaheadDry)
	}
}

type stallTestSource struct {
	key         string
	chunks      [][]byte
	exactSizes  bool
	exactPrefix int
	bitrateBps  int64
	steady      int
	maxWorkers  int

	fetchFn    func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error)
	fallbackFn func(ctx context.Context, start, end int64) (VerifiedRangeStream, error)
}

func (s *stallTestSource) Key() string      { return s.key }
func (s *stallTestSource) ExactSizes() bool { return s.exactSizes }
func (s *stallTestSource) BitrateBps() int64 {
	return s.bitrateBps
}
func (s *stallTestSource) SteadyWorkers() int { return s.steady }
func (s *stallTestSource) MaxWorkers() int    { return s.maxWorkers }
func (s *stallTestSource) ExactPrefixChunks() int {
	return s.exactPrefix
}
func (s *stallTestSource) Chunks() []ChunkRef {
	refs := make([]ChunkRef, len(s.chunks))
	for i, ch := range s.chunks {
		refs[i] = ChunkRef{Index: i, Key: string(rune('a' + i)), Size: int64(len(ch))}
	}
	return refs
}
func (s *stallTestSource) Fetch(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
	if s.fetchFn != nil {
		return s.fetchFn(ctx, ref, class)
	}
	return append([]byte(nil), s.chunks[ref.Index]...), nil
}
func (s *stallTestSource) OpenVerifiedFallback(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
	if s.fallbackFn != nil {
		return s.fallbackFn(ctx, start, end)
	}
	return nil, ErrStallFallbackUnavailable
}

type sliceRangeStream struct {
	data []byte
}

func (s *sliceRangeStream) StreamTo(ctx context.Context, w io.Writer) (int64, error) {
	n, err := w.Write(s.data)
	return int64(n), err
}

func TestStreamStall_WatchdogTriggersInFlightAndFallbackTakesOver(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 256) // 4096 bytes
	chunks := [][]byte{
		payload[0:1024],
		payload[1024:2048],
		payload[2048:3072],
		payload[3072:4096],
	}

	var sawSignal atomic.Bool
	var fallbackOpened atomic.Int32
	src := &stallTestSource{
		key:        "stall-fallback-test",
		chunks:     chunks,
		exactSizes: false,
		bitrateBps: 80_000_000,
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			if sig := StallSignalFromContext(ctx); sig != nil {
				sawSignal.Store(true)
			}
			// Simulate hung primary NNTP source until cancelled.
			<-ctx.Done()
			return nil, ctx.Err()
		},
		fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
			fallbackOpened.Add(1)
			return &sliceRangeStream{data: payload[start : end+1]}, nil
		},
	}

	cache := New(Config{
		ReadaheadEnabled:     true,
		ReadaheadWorkers:     2,
		ReadaheadMaxSegments: 4,
		MinBufferSegments:    1,
		DiskCachePath:        t.TempDir(),
		DiskCacheSizeMB:      8,
		StallWindow:          60 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	rec := httptest.NewRecorder()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := cache.Stream(ctx, src, ModeDisk, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("body length=%d, content mismatch against expected %d bytes", rec.Body.Len(), len(payload))
	}
	if !sawSignal.Load() {
		t.Fatal("expected StallSignal to propagate through fetchCoalesced to Fetch")
	}
	if fallbackOpened.Load() != 1 {
		t.Fatalf("fallbackOpened = %d, want 1", fallbackOpened.Load())
	}
	if got := cache.SnapshotMap()["stream_stalls"].(int64); got < 1 {
		t.Fatalf("stream_stalls = %d, want >= 1", got)
	}
}

func TestStreamStall_FallbackAbstainFallsBackToParallelFetch(t *testing.T) {
	payload := bytes.Repeat([]byte("abcdefgh"), 256) // 2048 bytes
	chunks := [][]byte{payload[0:1024], payload[1024:2048]}

	var fallbackCalls atomic.Int32
	src := &stallTestSource{
		key:        "stall-abstain-test",
		chunks:     chunks,
		exactSizes: false,
		bitrateBps: 80_000_000,
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			sig := StallSignalFromContext(ctx)
			if sig == nil {
				return nil, errors.New("missing stall signal")
			}
			// Block until stall signal fires, then simulate secondary provider winning fast.
			select {
			case <-sig.Done():
				time.Sleep(15 * time.Millisecond)
				return append([]byte(nil), chunks[ref.Index]...), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
			fallbackCalls.Add(1)
			return nil, ErrStallFallbackUnavailable
		},
	}

	cache := New(Config{
		ReadaheadEnabled: false,
		DiskCachePath:    t.TempDir(),
		DiskCacheSizeMB:  8,
		StallWindow:      50 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	rec := httptest.NewRecorder()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := cache.Stream(ctx, src, ModeDisk, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("body mismatch: got %d bytes", rec.Body.Len())
	}
	// Abstain is cached for the rest of the stream so chunk 1 doesn't re-probe.
	if got := fallbackCalls.Load(); got != 1 {
		t.Fatalf("fallbackCalls = %d, want 1 (cached abstain)", got)
	}
}

func TestStreamStall_AbstainsCrossLaneOnInexactMidFileOffset(t *testing.T) {
	payload := bytes.Repeat([]byte("xyz12345"), 512) // 4096 bytes
	chunks := [][]byte{
		payload[0:1024],
		payload[1024:2048],
		payload[2048:3072],
		payload[3072:4096],
	}

	var fallbackCalls atomic.Int32
	var mu sync.Mutex
	calls := 0
	src := &stallTestSource{
		key:         "stall-inexact-offset",
		chunks:      chunks,
		exactSizes:  false,
		exactPrefix: 0, // chunks 0..1 offsets NOT recorded
		bitrateBps:  80_000_000,
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			mu.Lock()
			calls++
			c := calls
			mu.Unlock()
			if c == 1 {
				// First chunk of the mid-file range succeeds fast (emitted > 0).
				return append([]byte(nil), chunks[ref.Index]...), nil
			}
			// Second chunk stalls until stall signal fires, then returns via NNTP failover.
			sig := StallSignalFromContext(ctx)
			select {
			case <-sig.Done():
				return append([]byte(nil), chunks[ref.Index]...), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
			fallbackCalls.Add(1)
			return &sliceRangeStream{data: payload[start : end+1]}, nil
		},
	}

	cache := New(Config{
		ReadaheadEnabled: false,
		DiskCachePath:    t.TempDir(),
		DiskCacheSizeMB:  8,
		StallWindow:      50 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	rec := httptest.NewRecorder()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// Start mid-file at chunk 2 (bytes 2048-4095). Chunk 2 succeeds (emitted=1024),
	// then chunk 3 stalls: because exactPrefix=0 < work[0]=2 and emitted>0,
	// cross-lane whole-range fallback must abstain rather than guess the seam offset.
	if err := cache.Stream(ctx, src, ModeNone, int64(len(payload)), rec, "bytes=2048-4095", 1); err != nil {
		t.Fatalf("Stream error: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), payload[2048:4096]) {
		t.Fatalf("body mismatch: got %d bytes", rec.Body.Len())
	}
	if fallbackCalls.Load() != 0 {
		t.Fatalf("fallbackCalls = %d, want 0 for inexact mid-file offset after emitted > 0", fallbackCalls.Load())
	}
}

// REVIEW #8749 finding 2: a playback follower that joins a fetch led by a
// signal-less caller (prewarm) must still be able to make that outstanding
// fetch see its stall.
func TestFetchCoalesced_FollowerStallReachesSignallessLeader(t *testing.T) {
	cache := New(Config{
		DiskCachePath:   t.TempDir(),
		DiskCacheSizeMB: 8,
		StallWindow:     time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	want := []byte("secondary-provider-bytes")
	fetchStarted := make(chan struct{})
	src := &stallTestSource{
		key:    "coalesced-stall",
		chunks: [][]byte{want},
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			close(fetchStarted)
			sig := StallSignalFromContext(ctx)
			if sig == nil {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			select {
			case <-sig.Done(): // the secondary provider wins once stalled
				return append([]byte(nil), want...), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	ref := src.Chunks()[0]
	key := cache.payloadKey(src, ref)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	leaderDone := make(chan error, 1)
	go func() { // prewarm leader: no StallSignal
		_, err, _ := cache.fetchCoalesced(ctx, src, ref, key, FetchReadahead)
		leaderDone <- err
	}()
	<-fetchStarted

	followerSig := NewStallSignal()
	followerCtx := WithStallSignal(ctx, followerSig)
	followerDone := make(chan []byte, 1)
	go func() {
		data, err, _ := cache.fetchCoalesced(followerCtx, src, ref, key, FetchDemand)
		if err != nil {
			t.Errorf("follower: %v", err)
		}
		followerDone <- data
	}()
	for cache.coalescedJoins.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	followerSig.Trigger(StallReasonLowThroughput)

	select {
	case got := <-followerDone:
		if !bytes.Equal(got, want) {
			t.Fatalf("follower got %q, want %q", got, want)
		}
	case <-ctx.Done():
		t.Fatal("follower stall never reached the in-flight leader fetch")
	}
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader: %v", err)
	}
}

// REVIEW #8749 finding 1: a fast upstream with a client whose Write blocks
// longer than the window must never trigger a dry-buffer (or low-rate)
// stall, on this chunk or on the next one.
func TestStallDetector_BlockedClientWriteNeverCountsAsDry(t *testing.T) {
	sig := NewStallSignal()
	d := newStreamStallDetector(3*time.Second, 80_000_000, true, sig)
	t0 := time.Unix(1_000_000, 0)

	// Chunk 1: demand miss at t0, upstream returns 1 MB in 10ms, client
	// Write blocks 4s.
	d.BeginWait(t0, true)
	if triggered, reason := d.RecordChunk(t0.Add(4010*time.Millisecond), 1_000_000, 10*time.Millisecond, 4*time.Second, false, false, 0, true); triggered {
		t.Fatalf("chunk 1 triggered %q on a paused client", reason)
	}
	// Chunk 2: another fast miss right after the write returns.
	d.BeginWait(t0.Add(4010*time.Millisecond), true)
	if triggered, reason := d.CheckInFlight(t0.Add(4015 * time.Millisecond)); triggered {
		t.Fatalf("in-flight check triggered %q on a paused client", reason)
	}
	if triggered, reason := d.RecordChunk(t0.Add(4020*time.Millisecond), 1_000_000, 10*time.Millisecond, 0, false, false, 0, true); triggered {
		t.Fatalf("chunk 2 triggered %q on a paused client", reason)
	}
	if sig.Stalled() {
		t.Fatal("signal stalled on a paused client with a fast source")
	}

	// A genuinely dry upstream still trips: misses that each take 1.1s of
	// upstream time cross the 3s window on the third chunk.
	at := t0.Add(4020 * time.Millisecond)
	var fired bool
	for i := 0; i < 3 && !fired; i++ {
		d.BeginWait(at, true)
		at = at.Add(1100 * time.Millisecond)
		fired, _ = d.RecordChunk(at, 1_000_000, 1100*time.Millisecond, 0, false, false, 0, true)
	}
	if !fired {
		t.Fatal("a genuinely dry upstream must still trigger")
	}
}

// REVIEW #8884 finding 2: an indexed disk chunk whose file vanished (e.g. a
// concurrent eviction) must not take the unraced fast path: with a hung
// upstream, the verified cross-lane fallback still has to win.
func TestStreamStall_MissingDiskFileStillRacesFallback(t *testing.T) {
	payload := bytes.Repeat([]byte("disk-miss-xlane-"), 128) // 2048 bytes
	chunks := [][]byte{payload[0:1024], payload[1024:2048]}

	var hang atomic.Bool
	var fallbackOpened atomic.Int32
	src := &stallTestSource{
		key:        "stall-missing-disk-file",
		chunks:     chunks,
		bitrateBps: 80_000_000,
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			if hang.Load() {
				<-ctx.Done() // single hung NNTP provider
				return nil, ctx.Err()
			}
			return append([]byte(nil), chunks[ref.Index]...), nil
		},
		fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
			fallbackOpened.Add(1)
			return &sliceRangeStream{data: payload[start : end+1]}, nil
		},
	}

	cache := New(Config{
		ReadaheadEnabled: false,
		DiskCachePath:    t.TempDir(),
		DiskCacheSizeMB:  8,
		StallWindow:      60 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// Warm the disk index, then remove the chunk files behind its back.
	if err := cache.Stream(ctx, src, ModeDisk, int64(len(payload)), httptest.NewRecorder(), "", 1); err != nil {
		t.Fatalf("warm Stream: %v", err)
	}
	var paths []string
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		paths = paths[:0]
		cache.mu.Lock()
		for _, e := range cache.diskEntries {
			paths = append(paths, e.path)
		}
		cache.mu.Unlock()
		if len(paths) == len(chunks) {
			break
		}
	}
	if len(paths) != len(chunks) {
		t.Fatalf("disk entries = %d, want %d", len(paths), len(chunks))
	}
	for _, p := range paths {
		if err := os.Remove(p); err != nil {
			t.Fatalf("remove %s: %v", p, err)
		}
	}

	hang.Store(true)
	rec := httptest.NewRecorder()
	if err := cache.Stream(ctx, src, ModeDisk, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v (fallback opened %d)", err, fallbackOpened.Load())
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("body mismatch: got %d bytes, want %d", rec.Body.Len(), len(payload))
	}
	if fallbackOpened.Load() != 1 {
		t.Fatalf("fallbackOpened = %d, want 1", fallbackOpened.Load())
	}
}

type partialRangeStream struct {
	data []byte
	err  error
}

func (s *partialRangeStream) StreamTo(ctx context.Context, w io.Writer) (int64, error) {
	n, err := w.Write(s.data)
	if err != nil {
		return int64(n), err
	}
	return int64(n), s.err
}

// REVIEW #8907: a verified fallback that fails part-way resumes from the
// primary source byte-exact (exact-size source: whole chunks the fallback
// already sent are skipped without a fetch) instead of truncating.
func TestStreamStall_PartialFallbackResumesPrimaryByteExact(t *testing.T) {
	payload := bytes.Repeat([]byte("resume-after-partial-fallback!!!"), 128) // 4096 bytes
	chunks := [][]byte{payload[0:1024], payload[1024:2048], payload[2048:3072], payload[3072:4096]}

	var mu sync.Mutex
	fetched := map[int]int{}
	var fallbackStart atomic.Int64
	fallbackStart.Store(-1)
	opened := make(chan struct{})
	var openOnce sync.Once
	src := &stallTestSource{
		key:        "stall-partial-fallback",
		chunks:     chunks,
		exactSizes: true,
		bitrateBps: 80_000_000,
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			mu.Lock()
			fetched[ref.Index]++
			mu.Unlock()
			// Slow until the fallback has opened, so the fallback wins the
			// race at chunk 0 deterministically; fine afterwards.
			select {
			case <-opened:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			select {
			case <-time.After(20 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return append([]byte(nil), chunks[ref.Index]...), nil
		},
		fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
			fallbackStart.CompareAndSwap(-1, start)
			defer openOnce.Do(func() { close(opened) })
			// Block 0 verified (2600 bytes), then the next block is unavailable.
			stop := start + 2600
			if stop > end+1 {
				stop = end + 1
			}
			return &partialRangeStream{data: payload[start:stop], err: ErrStallFallbackUnavailable}, nil
		},
	}

	cache := New(Config{
		DiskCachePath:   t.TempDir(),
		DiskCacheSizeMB: 8,
		StallWindow:     50 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	if err := cache.Stream(ctx, src, ModeNone, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v (got %d bytes)", err, rec.Body.Len())
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("body mismatch: got %d bytes, want %d", rec.Body.Len(), len(payload))
	}
	if got := fallbackStart.Load(); got != 0 {
		t.Fatalf("fallback opened at %d, want 0", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if fetched[1] != 0 {
		t.Fatalf("chunk 1 fetched %d times; the fallback already sent it whole", fetched[1])
	}
	if fetched[2] < 1 || fetched[3] < 1 {
		t.Fatalf("chunks 2/3 not fetched after resume: %v", fetched)
	}
}

// REVIEW #9033: the handoff chunk itself, delivered in full by the failed
// fallback, must not be refetched; here it is permanently unavailable on the
// primary while the remaining chunks are fine.
func TestStreamStall_PartialFallbackSkipsDeliveredHandoffChunk(t *testing.T) {
	payload := bytes.Repeat([]byte("handoff-chunk-never-refetched!!!"), 128) // 4096 bytes
	chunks := [][]byte{payload[0:1024], payload[1024:2048], payload[2048:3072], payload[3072:4096]}

	var mu sync.Mutex
	fetched := map[int]int{}
	src := &stallTestSource{
		key:        "stall-partial-fallback-handoff",
		chunks:     chunks,
		exactSizes: true,
		bitrateBps: 80_000_000,
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			mu.Lock()
			fetched[ref.Index]++
			mu.Unlock()
			if ref.Index == 0 {
				<-ctx.Done() // chunk 0 never comes back from the primary
				return nil, ctx.Err()
			}
			return append([]byte(nil), chunks[ref.Index]...), nil
		},
		fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
			stop := start + 2600
			if stop > end+1 {
				stop = end + 1
			}
			return &partialRangeStream{data: payload[start:stop], err: ErrStallFallbackUnavailable}, nil
		},
	}

	cache := New(Config{
		DiskCachePath:   t.TempDir(),
		DiskCacheSizeMB: 8,
		StallWindow:     50 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	if err := cache.Stream(ctx, src, ModeNone, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v (got %d bytes)", err, rec.Body.Len())
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("body mismatch: got %d bytes, want %d", rec.Body.Len(), len(payload))
	}
	mu.Lock()
	defer mu.Unlock()
	if fetched[0] != 1 || fetched[1] != 0 {
		t.Fatalf("fetches = %v, want chunk 0 once (pre-stall) and chunk 1 never", fetched)
	}
}

// A client write error during the fallback is never resumed.
func TestStreamStall_FallbackClientWriteErrorIsFinal(t *testing.T) {
	payload := bytes.Repeat([]byte("client-gone-xx!!"), 128) // 2048 bytes
	chunks := [][]byte{payload[0:1024], payload[1024:2048]}
	var fetches atomic.Int32
	src := &stallTestSource{
		key:        "stall-fallback-client-gone",
		chunks:     chunks,
		exactSizes: true,
		bitrateBps: 80_000_000,
		fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
			fetches.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		},
		fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
			return &sliceRangeStream{data: payload[start : end+1]}, nil
		},
	}
	cache := New(Config{
		DiskCachePath:   t.TempDir(),
		DiskCacheSizeMB: 8,
		StallWindow:     50 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	w := &failingWriter{header: http.Header{}}
	err := cache.Stream(ctx, src, ModeNone, int64(len(payload)), w, "", 1)
	if err == nil || !errors.Is(err, errClientGone) {
		t.Fatalf("Stream err = %v, want client write error", err)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetches = %d, want 1 (no resume after a client write error)", got)
	}
}

var errClientGone = errors.New("client gone")

type failingWriter struct {
	header http.Header
}

func (f *failingWriter) Header() http.Header       { return f.header }
func (f *failingWriter) WriteHeader(int)           {}
func (f *failingWriter) Write([]byte) (int, error) { return 0, errClientGone }

// NEXT #9770: with an unknown bitrate, a dry read-ahead must not declare a
// stall until the client has been served StallUnknownBitrateMinBytes.
func TestStallDetector_UnknownBitrateDryNeedsMinDelivered(t *testing.T) {
	sig := NewStallSignal()
	d := newStreamStallDetector(3*time.Second, 0, true, sig)
	d.dryMinBytes = StallUnknownBitrateMinBytes
	t0 := time.Date(2026, 12, 19, 16, 0, 0, 0, time.UTC)

	// Probe-sized read: 500 KB, then a long dry wait.
	d.RecordChunk(t0.Add(1*time.Second), 500_000, 1*time.Second, 0, false, false, 0, true)
	d.BeginWait(t0.Add(1*time.Second), true)
	if rem := d.TimeUntilStall(t0.Add(2 * time.Second)); rem != 0 {
		t.Fatalf("TimeUntilStall = %v before min bytes, want 0 (no watchdog)", rem)
	}
	if triggered, reason := d.CheckInFlight(t0.Add(10 * time.Second)); triggered {
		t.Fatalf("stall %q fired after only 500 KB with unknown bitrate", reason)
	}
	if triggered, reason := d.RecordChunk(t0.Add(11*time.Second), 500_000, 10*time.Second, 0, false, false, 0, true); triggered {
		t.Fatalf("stall %q fired on RecordChunk below min bytes", reason)
	}
	if sig.Stalled() {
		t.Fatal("signal stalled below min bytes")
	}

	// Past the floor, the same dry pattern triggers.
	d.RecordChunk(t0.Add(12*time.Second), StallUnknownBitrateMinBytes, 1*time.Millisecond, 0, true, false, 3, true)
	d.BeginWait(t0.Add(12*time.Second), true)
	triggered, reason := d.CheckInFlight(t0.Add(16 * time.Second))
	if !triggered || reason != StallReasonReadaheadDry {
		t.Fatalf("triggered=%v reason=%q after min bytes, want true/%q", triggered, reason, StallReasonReadaheadDry)
	}
}

// NEXT #9770: a probe request (WithProbe) never runs stall detection, so a
// slow source logs no stream_stall_detected, counts no stall and opens no
// fallback; the same source without WithProbe does stall.
func TestStreamStall_ProbeRequestSkipsDetection(t *testing.T) {
	payload := bytes.Repeat([]byte("probe-ab"), 256) // 2048 bytes
	chunks := [][]byte{payload[0:1024], payload[1024:2048]}
	var fallbackCalls atomic.Int32
	newSrc := func(key string) *stallTestSource {
		return &stallTestSource{
			key:        key,
			chunks:     chunks,
			bitrateBps: 80_000_000,
			fetchFn: func(ctx context.Context, ref ChunkRef, class FetchClass) ([]byte, error) {
				// Slow source: 150 ms per chunk, well past the 30 ms window.
				select {
				case <-time.After(150 * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return append([]byte(nil), chunks[ref.Index]...), nil
			},
			fallbackFn: func(ctx context.Context, start, end int64) (VerifiedRangeStream, error) {
				fallbackCalls.Add(1)
				return nil, ErrStallFallbackUnavailable
			},
		}
	}
	run := func(ctx context.Context, key string, logW io.Writer) *Cache {
		cache := New(Config{
			ReadaheadEnabled:     true,
			ReadaheadWorkers:     2,
			ReadaheadMaxSegments: 4,
			MinBufferSegments:    1,
			DiskCachePath:        t.TempDir(),
			DiskCacheSizeMB:      8,
			StallWindow:          30 * time.Millisecond,
		}, slog.New(slog.NewTextHandler(logW, nil)))
		t.Cleanup(cache.Close)
		rec := httptest.NewRecorder()
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := cache.Stream(ctx, newSrc(key), ModeDisk, int64(len(payload)), rec, "", 1); err != nil {
			t.Fatalf("%s: Stream error: %v", key, err)
		}
		if !bytes.Equal(rec.Body.Bytes(), payload) {
			t.Fatalf("%s: body mismatch: got %d bytes", key, rec.Body.Len())
		}
		return cache
	}

	var logBuf syncBuffer
	probe := run(WithProbe(context.Background()), "stall-probe-test", &logBuf)
	if got := probe.SnapshotMap()["stream_stalls"].(int64); got != 0 {
		t.Fatalf("stream_stalls = %d on a probe, want 0", got)
	}
	if bytes.Contains(logBuf.Bytes(), []byte("stream_stall_detected")) {
		t.Fatalf("probe logged stream_stall_detected:\n%s", logBuf.Bytes())
	}
	if fallbackCalls.Load() != 0 {
		t.Fatalf("probe opened the stall fallback %d times, want 0", fallbackCalls.Load())
	}

	control := run(context.Background(), "stall-probe-control", io.Discard)
	if got := control.SnapshotMap()["stream_stalls"].(int64); got < 1 {
		t.Fatalf("control stream_stalls = %d, want >= 1", got)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}
