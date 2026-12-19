package api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/mediatruth"
	"github.com/darkharrbor/darkharrbor/internal/rangecache"
	"github.com/darkharrbor/darkharrbor/internal/store"
)

func TestStreamBitrateForItem(t *testing.T) {
	if got := streamBitrateForItem(nil, "0"); got != 0 {
		t.Fatalf("nil item bitrate = %d, want 0", got)
	}
	item := &store.Item{
		Metadata: store.SubmissionMetadata{
			MediaFacts:       &mediatruth.Facts{BitRate: 77_000_000},
			MediaFactsFileID: "0",
		},
	}
	if got := streamBitrateForItem(item, "0"); got != 77_000_000 {
		t.Fatalf("matching fileID bitrate = %d, want 77000000", got)
	}
	if got := streamBitrateForItem(item, "1"); got != 0 {
		t.Fatalf("mismatched fileID bitrate = %d, want 0", got)
	}
	item.Metadata.MediaFactsFileID = ""
	if got := streamBitrateForItem(item, "1"); got != 77_000_000 {
		t.Fatalf("single-file bitrate = %d, want 77000000", got)
	}
}

func TestCDNStreamStall_FailsOverToAltProviderAndAdopts(t *testing.T) {
	payload := bytes.Repeat([]byte("cdn-stall-payload-"), 256) // 4608 bytes
	serveRange := func(w http.ResponseWriter, r *http.Request) {
		spec := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
		parts := strings.SplitN(spec, "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if end >= int64(len(payload)) {
			end = int64(len(payload)) - 1
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}

	// Primary CDN stalls on window fetches (after responding to the 0-0 probe if any).
	primaryGate := make(chan struct{})
	defer close(primaryGate)
	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-primaryGate:
		case <-r.Context().Done():
			return
		}
		serveRange(w, r)
	}))
	defer primarySrv.Close()

	var altHits atomic.Int32
	altSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		altHits.Add(1)
		serveRange(w, r)
	}))
	defer altSrv.Close()

	var confirmCalls atomic.Int32
	src := makeCDNSourceFromCache(primarySrv.URL, 1536, int64(len(payload)), "video/x-matroska", nil)
	src.key = "torrent|stall-cdn-item"
	src.bitrateBps = 77_000_000
	src.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	src.altCandidates = []altProviderCandidate{{
		name: "alt-debrid",
		confirm: func(ctx context.Context) (cdnReResolver, error) {
			confirmCalls.Add(1)
			return func(rctx context.Context) (string, error) {
				return altSrv.URL, nil
			}, nil
		},
	}}

	cache := rangecache.New(rangecache.Config{
		ReadaheadEnabled: false,
		DiskCachePath:    t.TempDir(),
		DiskCacheSizeMB:  8,
		StallWindow:      60 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	if err := cache.Stream(ctx, src, rangecache.ModeNone, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("streamed bytes mismatch: got %d, want %d", rec.Body.Len(), len(payload))
	}
	if confirmCalls.Load() != 1 {
		t.Fatalf("confirmCalls = %d, want 1", confirmCalls.Load())
	}
	if altHits.Load() < 3 {
		t.Fatalf("altHits = %d, want >= 3 (adopted for all 3 windows)", altHits.Load())
	}
	if !src.isStallAdopted() {
		t.Fatal("expected alternate provider to be marked stallAdopted")
	}
}

// REVIEW #8749 finding 3: a hung alternate debrid provider must not hold back
// a hash-proven cross-lane copy that is available immediately.
func TestCDNStreamStall_HungAltProviderDoesNotBlockCrossLane(t *testing.T) {
	payload := bytes.Repeat([]byte("cdn-xlane-payload-"), 256) // 4608 bytes

	primaryGate := make(chan struct{})
	defer close(primaryGate)
	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-primaryGate:
		case <-r.Context().Done():
		}
	}))
	defer primarySrv.Close()

	src := makeCDNSourceFromCache(primarySrv.URL, 1536, int64(len(payload)), "video/x-matroska", nil)
	src.key = "torrent|stall-xlane-item"
	src.bitrateBps = 77_000_000
	src.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	src.altCandidates = []altProviderCandidate{{
		name: "hung-alt",
		confirm: func(ctx context.Context) (cdnReResolver, error) {
			<-ctx.Done() // hangs until the request deadline or cancel
			return nil, ctx.Err()
		},
	}}
	var crossLaneCalls atomic.Int32
	src.crossLaneRecover = func(ctx context.Context, start, end int64) (torrentCrossLaneResult, error) {
		crossLaneCalls.Add(1)
		data := append([]byte(nil), payload[start:end+1]...)
		return torrentCrossLaneResult{data: data, blocks: 1, bytes: int64(len(data))}, nil
	}

	cache := rangecache.New(rangecache.Config{
		ReadaheadEnabled: false,
		DiskCachePath:    t.TempDir(),
		DiskCacheSizeMB:  8,
		StallWindow:      60 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	if err := cache.Stream(ctx, src, rangecache.ModeNone, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v (cross-lane calls %d)", err, crossLaneCalls.Load())
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("streamed bytes mismatch: got %d, want %d", rec.Body.Len(), len(payload))
	}
	if crossLaneCalls.Load() < 1 {
		t.Fatal("cross-lane recovery never ran")
	}
}

// REVIEW #8884 finding 1: after a stall-adopted alternate, that alternate can
// hang too. Hash-proven cross-lane recovery must still rescue later windows.
func TestCDNStreamStall_CrossLaneAfterAdoptedAltHangs(t *testing.T) {
	payload := bytes.Repeat([]byte("cdn-adopt-xlane-p-"), 256) // 4608 bytes, 3 windows

	gate := make(chan struct{})
	defer close(gate)
	hangUntilDone := func(r *http.Request) {
		select {
		case <-gate:
		case <-r.Context().Done():
		}
	}
	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hangUntilDone(r) // primary hangs on every window
	}))
	defer primarySrv.Close()
	var altWindow0 atomic.Int32
	altSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		spec := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
		parts := strings.SplitN(spec, "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if start != 0 || end == 0 {
			hangUntilDone(r) // the adopted alternate hangs from window 1 on
			return
		}
		altWindow0.Add(1)
		if end >= int64(len(payload)) {
			end = int64(len(payload)) - 1
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer altSrv.Close()

	src := makeCDNSourceFromCache(primarySrv.URL, 1536, int64(len(payload)), "video/x-matroska", nil)
	src.key = "torrent|stall-adopt-xlane-item"
	src.bitrateBps = 77_000_000
	src.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	src.adoptedCrossLaneGrace = 50 * time.Millisecond
	src.altCandidates = []altProviderCandidate{{
		name: "alt-then-hang",
		confirm: func(ctx context.Context) (cdnReResolver, error) {
			return func(context.Context) (string, error) { return altSrv.URL, nil }, nil
		},
	}}
	var crossLaneWins atomic.Int32
	src.crossLaneRecover = func(ctx context.Context, start, end int64) (torrentCrossLaneResult, error) {
		if start == 0 { // no cross-lane copy of window 0: the alternate wins it
			<-ctx.Done()
			return torrentCrossLaneResult{}, ctx.Err()
		}
		crossLaneWins.Add(1)
		data := append([]byte(nil), payload[start:end+1]...)
		return torrentCrossLaneResult{data: data, blocks: 1, bytes: int64(len(data))}, nil
	}

	cache := rangecache.New(rangecache.Config{
		ReadaheadEnabled: false,
		DiskCachePath:    t.TempDir(),
		DiskCacheSizeMB:  8,
		StallWindow:      60 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer cache.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	if err := cache.Stream(ctx, src, rangecache.ModeNone, int64(len(payload)), rec, "", 1); err != nil {
		t.Fatalf("Stream error: %v (alt window0 %d, cross-lane wins %d)", err, altWindow0.Load(), crossLaneWins.Load())
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("streamed bytes mismatch: got %d, want %d", rec.Body.Len(), len(payload))
	}
	if !src.isStallAdopted() || altWindow0.Load() < 1 {
		t.Fatalf("alternate not adopted for window 0 (adopted=%v hits=%d)", src.isStallAdopted(), altWindow0.Load())
	}
	if crossLaneWins.Load() < 2 {
		t.Fatalf("cross-lane wins = %d, want >= 2 (windows 1 and 2)", crossLaneWins.Load())
	}
}
