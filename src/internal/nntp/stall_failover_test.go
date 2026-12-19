package nntp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5" // #nosec G501 -- PAR2 IFSC block hashes are MD5.
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	archiveparser "github.com/darkharrbor/darkharrbor/internal/archive"
	"github.com/darkharrbor/darkharrbor/internal/contentproof"
	"github.com/darkharrbor/darkharrbor/internal/rangecache"
)

type scriptedNNTPServer struct {
	ln       net.Listener
	mu       sync.Mutex
	articles map[string][]byte
	delay    time.Duration
	gate     chan struct{} // when non-nil, BODY waits until closed before replying
	bodies   atomic.Int32
}

func startScriptedNNTPServer(t *testing.T, articles map[string][]byte, delay time.Duration, gate chan struct{}) *scriptedNNTPServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &scriptedNNTPServer{
		ln:       ln,
		articles: articles,
		delay:    delay,
		gate:     gate,
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	return s
}

func (s *scriptedNNTPServer) hostPort(t *testing.T) (string, int) {
	t.Helper()
	host, portStr, err := net.SplitHostPort(s.ln.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}
	return host, port
}

func (s *scriptedNNTPServer) bodyCount() int {
	return int(s.bodies.Load())
}

func encodeTestYEnc(payload []byte, totalSize int64) []byte {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "=ybegin line=128 size=%d name=movie.mkv\r\n", totalSize)
	lineLen := 0
	for _, b := range payload {
		enc := byte((int(b) + 42) % 256)
		if enc == 0x00 || enc == 0x0A || enc == 0x0D || enc == '=' || (lineLen == 0 && enc == '.') {
			buf.WriteByte('=')
			buf.WriteByte(byte((int(enc) + 64) % 256))
			lineLen += 2
		} else {
			buf.WriteByte(enc)
			lineLen++
		}
		if lineLen >= 128 {
			buf.WriteString("\r\n")
			lineLen = 0
		}
	}
	if lineLen > 0 {
		buf.WriteString("\r\n")
	}
	crc := crc32.ChecksumIEEE(payload)
	fmt.Fprintf(&buf, "=yend size=%d pcrc32=%08x\r\n.\r\n", len(payload), crc)
	return buf.Bytes()
}

func (s *scriptedNNTPServer) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	_, _ = c.Write([]byte("200 ready\r\n"))
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		cmd := strings.TrimRight(line, "\r\n")
		upper := strings.ToUpper(cmd)
		switch {
		case strings.HasPrefix(upper, "AUTHINFO USER"):
			_, _ = c.Write([]byte("381 pass\r\n"))
		case strings.HasPrefix(upper, "AUTHINFO PASS"):
			_, _ = c.Write([]byte("281 ok\r\n"))
		case strings.HasPrefix(upper, "BODY"):
			s.bodies.Add(1)
			id := strings.TrimSpace(strings.TrimPrefix(cmd, "BODY"))
			id = strings.TrimSuffix(strings.TrimPrefix(id, "<"), ">")
			if s.gate != nil {
				<-s.gate
			}
			if s.delay > 0 {
				time.Sleep(s.delay)
			}
			s.mu.Lock()
			payload, ok := s.articles[id]
			s.mu.Unlock()
			if !ok {
				_, _ = c.Write([]byte("430 no such article\r\n"))
				continue
			}
			_, _ = c.Write([]byte("222 body follows\r\n"))
			_, _ = c.Write(encodeTestYEnc(payload, int64(len(payload))))
		case strings.HasPrefix(upper, "QUIT"):
			_, _ = c.Write([]byte("205 bye\r\n"))
			return
		default:
			_, _ = c.Write([]byte("500 unknown\r\n"))
		}
	}
}

func newScriptedPool(t *testing.T, s *scriptedNNTPServer, maxConns int, name string) *Pool {
	t.Helper()
	host, port := s.hostPort(t)
	p := NewPool(PoolConfig{
		Host:        host,
		Port:        port,
		MaxConns:    maxConns,
		DialTimeout: 2 * time.Second,
		IdleTimeout: time.Minute,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(p.Close)
	p.setFinalRungAccounting(name, nil)
	return p
}

func TestFetchArticleStallAware_HealthyStreamNeverTouchesSecondary(t *testing.T) {
	want := []byte("healthy-primary-bytes")
	primarySrv := startScriptedNNTPServer(t, map[string][]byte{"seg1@ex": want}, 0, nil)
	secondarySrv := startScriptedNNTPServer(t, map[string][]byte{"seg1@ex": want}, 0, nil)

	primary := newScriptedPool(t, primarySrv, 2, "newshosting")
	secondary := newScriptedPool(t, secondarySrv, 2, "torbox")
	health := NewProviderHealth()
	primary.SetFailover([]*Pool{secondary}, health)

	sig := rangecache.NewStallSignal()
	ctx := rangecache.WithStallSignal(context.Background(), sig)

	var got []byte
	err := fetchArticleWithRetry(ctx, primary, nil, "stream", 0, "seg1@ex", func(b []byte) error {
		got = b
		return nil
	})
	if err != nil {
		t.Fatalf("fetch error: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if secondarySrv.bodyCount() != 0 {
		t.Fatalf("secondary bodyCount = %d, want 0 for healthy stream", secondarySrv.bodyCount())
	}
}

func TestFetchArticleStallAware_MidFetchStallRacesSecondaryAndWins(t *testing.T) {
	want := []byte("fast-torbox-payload-bytes")
	gate := make(chan struct{})
	defer close(gate)
	primarySrv := startScriptedNNTPServer(t, map[string][]byte{"seg1@ex": want}, 0, gate)
	secondarySrv := startScriptedNNTPServer(t, map[string][]byte{"seg1@ex": want}, 0, nil)

	primary := newScriptedPool(t, primarySrv, 2, "newshosting")
	secondary := newScriptedPool(t, secondarySrv, 2, "torbox")
	health := NewProviderHealth()
	primary.SetFailover([]*Pool{secondary}, health)

	sig := rangecache.NewStallSignal()
	ctx, cancel := context.WithTimeout(rangecache.WithStallSignal(context.Background(), sig), 3*time.Second)
	defer cancel()

	// Trigger stall mid-fetch while primary is blocked on gate.
	go func() {
		time.Sleep(40 * time.Millisecond)
		sig.Trigger(rangecache.StallReasonReadaheadDry)
	}()

	var got []byte
	err := fetchArticleWithRetry(ctx, primary, nil, "stream", 0, "seg1@ex", func(b []byte) error {
		got = b
		return nil
	})
	if err != nil {
		t.Fatalf("expected secondary stall failover to succeed, got: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if secondarySrv.bodyCount() != 1 {
		t.Fatalf("secondary bodyCount = %d, want 1", secondarySrv.bodyCount())
	}
	// Primary was cancelled because secondary won, not because primary is dead.
	if b := health.Backoff("newshosting"); b != 0 {
		t.Fatalf("cancelled primary must not be backed off, got %v", b)
	}
}

func TestFetchArticleStallAware_SecondaryMissingStillLetsPrimaryWin(t *testing.T) {
	want := []byte("primary-has-article-secondary-430")
	primarySrv := startScriptedNNTPServer(t, map[string][]byte{"seg1@ex": want}, 60*time.Millisecond, nil)
	secondarySrv := startScriptedNNTPServer(t, map[string][]byte{}, 0, nil) // 430 missing

	primary := newScriptedPool(t, primarySrv, 2, "newshosting")
	secondary := newScriptedPool(t, secondarySrv, 2, "torbox")
	health := NewProviderHealth()
	primary.SetFailover([]*Pool{secondary}, health)

	sig := rangecache.NewStallSignal()
	sig.Trigger(rangecache.StallReasonLowThroughput)
	ctx := rangecache.WithStallSignal(context.Background(), sig)

	var got []byte
	err := fetchArticleWithRetry(ctx, primary, nil, "stream", 0, "seg1@ex", func(b []byte) error {
		got = b
		return nil
	})
	if err != nil {
		t.Fatalf("expected primary to still deliver when secondary returns 430, got: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if secondarySrv.bodyCount() != 1 {
		t.Fatalf("secondary bodyCount = %d, want 1", secondarySrv.bodyCount())
	}
}

func buildTestNZB(segs []struct {
	id   string
	size int
}) []byte {
	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><nzb><file subject="movie.mkv">`)
	buf.WriteString(`<segments>`)
	for i, seg := range segs {
		fmt.Fprintf(&buf, `<segment bytes="%d" number="%d">%s</segment>`, seg.size, i+1, seg.id)
	}
	buf.WriteString(`</segments></file></nzb>`)
	return buf.Bytes()
}

func TestNNTPStreamStall_ParallelFailoverToSecondProviderEndToEnd(t *testing.T) {
	segCount := 6
	segSize := 1024
	articles := make(map[string][]byte, segCount)
	segSpecs := make([]struct {
		id   string
		size int
	}, segCount)
	var expected bytes.Buffer
	for i := 0; i < segCount; i++ {
		id := fmt.Sprintf("seg-%d@stall.test", i)
		chunk := bytes.Repeat([]byte{byte('A' + i)}, segSize)
		articles[id] = chunk
		segSpecs[i] = struct {
			id   string
			size int
		}{id: id, size: segSize}
		expected.Write(chunk)
	}
	nzbData := buildTestNZB(segSpecs)

	// Primary is very slow (300ms/segment -> ~27 Kbit/s); secondary (torbox) is instant.
	primarySrv := startScriptedNNTPServer(t, articles, 300*time.Millisecond, nil)
	secondarySrv := startScriptedNNTPServer(t, articles, 0, nil)
	pHost, pPort := primarySrv.hostPort(t)
	sHost, sPort := secondarySrv.hostPort(t)

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := rangecache.New(rangecache.Config{
		ReadaheadEnabled:     true,
		ReadaheadWorkers:     4,
		ReadaheadMaxSegments: 6,
		MinBufferSegments:    1,
		DiskCachePath:        t.TempDir(),
		DiskCacheSizeMB:      8,
		StallWindow:          80 * time.Millisecond,
	}, log)
	defer rc.Close()

	pCfg := Config{Host: pHost, Port: pPort, Connections: 4}
	sCfg := Config{Host: sHost, Port: sPort, Connections: 4}
	pProv := New(pCfg, log)
	pProv.SetProviderName("newshosting")
	sProv := New(sCfg, log)
	sProv.SetProviderName("torbox")
	defer pProv.Close()
	defer sProv.Close()

	cacheCfg := CacheConfig{
		Mode:                 CacheModeDisk,
		TotalConnections:     4,
		DemandConnections:    2,
		ReadaheadConnections: 2,
		ReadaheadEnabled:     true,
		ReadaheadMaxSegments: 6,
		MinBufferSegments:    1,
	}
	pCache := NewSegmentCache(cacheCfg, pCfg, rc, log)
	sCache := NewSegmentCache(cacheCfg, sCfg, rc, log)
	defer pCache.Close()
	defer sCache.Close()
	pProv.SetCache(pCache)
	sProv.SetCache(sCache)

	health := NewProviderHealth()
	all := map[string]*NNTPProvider{"newshosting": pProv, "torbox": sProv}
	pProv.SetFailoverProviders([]string{"newshosting", "torbox"}, all, health)
	sProv.SetFailoverProviders([]string{"newshosting", "torbox"}, all, health)

	// Bitrate 80 Mbit/s: slow primary (~27 Kbit/s) + dry readahead triggers stall at 80ms.
	ctx, cancel := context.WithTimeout(rangecache.WithStreamBitrate(context.Background(), 80_000_000), 5*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	if err := pProv.Stream(ctx, "item-stall-1", nzbData, 0, rec, ""); err != nil {
		t.Fatalf("Stream error: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !bytes.Equal(rec.Body.Bytes(), expected.Bytes()) {
		t.Fatalf("streamed bytes mismatch: got %d, want %d", rec.Body.Len(), expected.Len())
	}
	if secondarySrv.bodyCount() == 0 {
		t.Fatal("expected failover NNTP provider (torbox) to fetch outstanding segments in parallel on stall")
	}
}

func TestNNTPStreamStall_CrossLaneHashProvenFallbackEndToEnd(t *testing.T) {
	// 4096-byte file split across 4 NNTP segments and 2 PAR2 IFSC blocks (2048 bytes each).
	media := bytes.Repeat([]byte("crosslane-verified-stream-bytes!"), 128) // 4096 bytes
	segSpecs := []struct {
		id   string
		size int
	}{
		{id: "cl-0@ex", size: 1024},
		{id: "cl-1@ex", size: 1024},
		{id: "cl-2@ex", size: 1024},
		{id: "cl-3@ex", size: 1024},
	}
	nzbData := buildTestNZB(segSpecs)

	// Build persisted PAR2 IFSC proof index for the 2 x 2048-byte blocks.
	sum0 := md5.Sum(media[0:2048])    // #nosec G401 -- PAR2 IFSC uses MD5.
	sum1 := md5.Sum(media[2048:4096]) // #nosec G401 -- PAR2 IFSC uses MD5.
	blockMD5 := append(append([]byte(nil), sum0[:]...), sum1[:]...)
	proofIndex := &archiveparser.PAR2ProofIndex{
		SliceSize: 2048,
		Files: []archiveparser.PAR2ProofFile{{
			NZBFileIndex: 0,
			Length:       int64(len(media)),
			BlockMD5:     blockMD5,
		}},
	}

	// Primary NNTP server is completely hung (no 2nd NNTP provider configured).
	gate := make(chan struct{})
	defer close(gate)
	hungSrv := startScriptedNNTPServer(t, map[string][]byte{
		"cl-0@ex": media[0:1024],
		"cl-1@ex": media[1024:2048],
		"cl-2@ex": media[2048:3072],
		"cl-3@ex": media[3072:4096],
	}, 0, gate)
	host, port := hungSrv.hostPort(t)

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := rangecache.New(rangecache.Config{
		ReadaheadEnabled:     true,
		ReadaheadWorkers:     2,
		ReadaheadMaxSegments: 4,
		MinBufferSegments:    1,
		DiskCachePath:        t.TempDir(),
		DiskCacheSizeMB:      8,
		StallWindow:          60 * time.Millisecond,
	}, log)
	defer rc.Close()

	cfg := Config{Host: host, Port: port, Connections: 4}
	prov := New(cfg, log)
	prov.SetProviderName("newshosting")
	defer prov.Close()
	sc := NewSegmentCache(CacheConfig{
		Mode:                 CacheModeDisk,
		TotalConnections:     4,
		DemandConnections:    2,
		ReadaheadConnections: 2,
		ReadaheadEnabled:     true,
		ReadaheadMaxSegments: 4,
		MinBufferSegments:    1,
	}, cfg, rc, log)
	defer sc.Close()
	prov.SetCache(sc)
	prov.SetPAR2Repair(func(ctx context.Context, itemID string) *archiveparser.PAR2ProofIndex {
		return proofIndex
	}, PAR2RepairBudget{MaxBytes: 16 << 20, MaxDuration: 5 * time.Second})

	var crossLaneBlocks atomic.Int32
	prov.SetCrossLaneRecovery(func(ctx context.Context, itemID string, fileIndex int, fileSize int64, proof PAR2Proof) (CrossLaneBlock, error) {
		crossLaneBlocks.Add(1)
		return CrossLaneBlock{
			Data: append([]byte(nil), media[proof.Offset:proof.Offset+proof.Length]...),
			Lane: contentproof.LaneTorrent,
		}, nil
	})

	ctx, cancel := context.WithTimeout(rangecache.WithStreamBitrate(context.Background(), 80_000_000), 4*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	// Request mid-file Range bytes=1000-3500: emitted==0 at stall so exact offset
	// is known and hash-proven cross-lane serves the exact range with zero NNTP reads.
	if err := prov.Stream(ctx, "item-cl-1", nzbData, 0, rec, "bytes=1000-3500"); err != nil {
		t.Fatalf("Stream error: %v", err)
	}
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", rec.Code)
	}
	wantSlice := media[1000:3501]
	if !bytes.Equal(rec.Body.Bytes(), wantSlice) {
		t.Fatalf("streamed range mismatch: got %d bytes, want %d bytes", rec.Body.Len(), len(wantSlice))
	}
	if crossLaneBlocks.Load() != 2 {
		t.Fatalf("crossLaneBlocks = %d, want 2", crossLaneBlocks.Load())
	}

	// Verify corrupt cross-lane bytes are rejected by IFSC verification (abstain, never served).
	prov.SetCrossLaneRecovery(func(ctx context.Context, itemID string, fileIndex int, fileSize int64, proof PAR2Proof) (CrossLaneBlock, error) {
		corrupt := append([]byte(nil), media[proof.Offset:proof.Offset+proof.Length]...)
		corrupt[0] ^= 0xff
		return CrossLaneBlock{Data: corrupt, Lane: contentproof.LaneTorrent}, nil
	})
	sess := prov.newPAR2RepairSession(context.Background(), "item-cl-1", ContentKey(nzbData), nzbData, NZBFile{
		Subject: "movie.mkv",
		Segments: []NZBSegment{
			{Number: 1, MessageID: "cl-0@ex", Bytes: 1024},
			{Number: 2, MessageID: "cl-1@ex", Bytes: 1024},
			{Number: 3, MessageID: "cl-2@ex", Bytes: 1024},
			{Number: 4, MessageID: "cl-3@ex", Bytes: 1024},
		},
	})
	if _, err := sess.OpenCrossLaneStream(context.Background(), 0, 2047); err != rangecache.ErrStallFallbackUnavailable {
		t.Fatalf("corrupt cross-lane bytes must abstain with ErrStallFallbackUnavailable, got: %v", err)
	}
}

// REVIEW #8907: a verified cross-lane copy that runs out part-way (block 0
// proven, block 1 unavailable) must not truncate the response: playback
// resumes byte-exact from the delayed-but-working NNTP source.
func TestNNTPStreamStall_PartialCrossLaneResumesFromNNTP(t *testing.T) {
	media := bytes.Repeat([]byte("partial-xlane-resume-nntp-bytes!"), 128) // 4096 bytes
	nzbData := buildTestNZB([]struct {
		id   string
		size int
	}{
		{id: "px-0@ex", size: 1024},
		{id: "px-1@ex", size: 1024},
		{id: "px-2@ex", size: 1024},
		{id: "px-3@ex", size: 1024},
	})
	sum0 := md5.Sum(media[0:2048])    // #nosec G401 -- PAR2 IFSC uses MD5.
	sum1 := md5.Sum(media[2048:4096]) // #nosec G401 -- PAR2 IFSC uses MD5.
	proofIndex := &archiveparser.PAR2ProofIndex{
		SliceSize: 2048,
		Files: []archiveparser.PAR2ProofFile{{
			NZBFileIndex: 0,
			Length:       int64(len(media)),
			BlockMD5:     append(append([]byte(nil), sum0[:]...), sum1[:]...),
		}},
	}

	// Primary NNTP is slow (100ms per article, stall window 60ms) but works.
	slowSrv := startScriptedNNTPServer(t, map[string][]byte{
		"px-0@ex": media[0:1024],
		"px-1@ex": media[1024:2048],
		"px-2@ex": media[2048:3072],
		"px-3@ex": media[3072:4096],
	}, 100*time.Millisecond, nil)
	host, port := slowSrv.hostPort(t)

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := rangecache.New(rangecache.Config{
		DiskCachePath:   t.TempDir(),
		DiskCacheSizeMB: 8,
		StallWindow:     60 * time.Millisecond,
	}, log)
	defer rc.Close()

	cfg := Config{Host: host, Port: port, Connections: 4}
	prov := New(cfg, log)
	prov.SetProviderName("newshosting")
	defer prov.Close()
	sc := NewSegmentCache(CacheConfig{
		Mode:                 CacheModeDisk,
		TotalConnections:     4,
		DemandConnections:    2,
		ReadaheadConnections: 2,
	}, cfg, rc, log)
	defer sc.Close()
	prov.SetCache(sc)
	prov.SetPAR2Repair(func(ctx context.Context, itemID string) *archiveparser.PAR2ProofIndex {
		return proofIndex
	}, PAR2RepairBudget{MaxBytes: 16 << 20, MaxDuration: 5 * time.Second})

	var block0, block1 atomic.Int32
	prov.SetCrossLaneRecovery(func(ctx context.Context, itemID string, fileIndex int, fileSize int64, proof PAR2Proof) (CrossLaneBlock, error) {
		if proof.Offset != 0 {
			block1.Add(1)
			return CrossLaneBlock{}, ErrCrossLaneAbstain
		}
		block0.Add(1)
		return CrossLaneBlock{
			Data: append([]byte(nil), media[0:2048]...),
			Lane: contentproof.LaneTorrent,
		}, nil
	})

	ctx, cancel := context.WithTimeout(rangecache.WithStreamBitrate(context.Background(), 80_000_000), 4*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	if err := prov.Stream(ctx, "item-px-1", nzbData, 0, rec, "bytes=0-4095"); err != nil {
		t.Fatalf("Stream error: %v (got %d bytes, block0 %d, block1 %d)", err, rec.Body.Len(), block0.Load(), block1.Load())
	}
	if !bytes.Equal(rec.Body.Bytes(), media) {
		t.Fatalf("streamed bytes mismatch: got %d bytes, want %d", rec.Body.Len(), len(media))
	}
	if block0.Load() < 1 || block1.Load() < 1 {
		t.Fatalf("cross-lane not exercised as scripted: block0 %d, block1 %d", block0.Load(), block1.Load())
	}
}

// cancelledNotYetDoneCtx models the instant after a client disconnect where
// the race's derived context is already cancelled (so every racer returns
// context.Canceled) but the select in fetchArticleStallAware has not yet
// observed ctx.Done(): only the result channel is ready. The first Done()
// call -- context.WithCancel propagating cancellation to raceCtx -- gets a
// closed channel; later calls get one that never closes.
type cancelledNotYetDoneCtx struct {
	context.Context
	calls atomic.Int32
}

var closedDoneCh = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

func (c *cancelledNotYetDoneCtx) Done() <-chan struct{} {
	if c.calls.Add(1) == 1 {
		return closedDoneCh
	}
	return make(chan struct{})
}
func (*cancelledNotYetDoneCtx) Err() error { return context.Canceled }

// A client disconnect while a stall-aware fetch is in flight is a
// cancellation, not ladder exhaustion: it must return ctx.Err() unwrapped and
// must never persist a final-rung event for the item.
func TestFetchArticleStallAware_CancelDoesNotReportFinalRung(t *testing.T) {
	primarySrv := startScriptedNNTPServer(t, map[string][]byte{"seg1@ex": []byte("p")}, 0, nil)
	secondarySrv := startScriptedNNTPServer(t, map[string][]byte{"seg1@ex": []byte("s")}, 0, nil)
	primary := newScriptedPool(t, primarySrv, 1, "newshosting")
	secondary := newScriptedPool(t, secondarySrv, 1, "torbox")
	var reported atomic.Int32
	primary.setFinalRungAccounting("newshosting", func(context.Context, FinalRungEvent) (int64, error) {
		reported.Add(1)
		return 1, nil
	})
	health := NewProviderHealth()
	primary.SetFailover([]*Pool{secondary}, health)

	for _, stalled := range []bool{false, true} {
		sig := rangecache.NewStallSignal()
		if stalled {
			sig.Trigger(rangecache.StallReasonReadaheadDry)
		}
		base := withAccountingItemID(context.Background(), "item-1")
		ctx := rangecache.WithStallSignal(&cancelledNotYetDoneCtx{Context: base}, sig)
		err := fetchArticleWithRetry(ctx, primary, nil, "stream", 0, "seg1@ex", func([]byte) error { return nil })
		if err != context.Canceled {
			t.Fatalf("stalled=%v: err = %v, want context.Canceled unwrapped", stalled, err)
		}
	}
	if n := reported.Load(); n != 0 {
		t.Fatalf("final-rung reported %d times on client cancel", n)
	}
	for _, name := range []string{"newshosting", "torbox"} {
		if b := health.Backoff(name); b != 0 {
			t.Fatalf("%s backed off %v after a client cancel", name, b)
		}
	}
}
