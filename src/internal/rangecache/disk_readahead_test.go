package rangecache

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

type deepSource struct{ *fakeChunkSource }

func (*deepSource) DiskReadaheadEnabled() bool { return true }

func TestDiskReadaheadWindowAndRetention(t *testing.T) {
	const chunk = 256 * 1024
	src := &deepSource{newFakeChunkSource("deep", chunk, chunk, chunk, chunk, chunk, chunk, chunk, chunk, chunk, chunk, chunk, chunk)}
	c := New(Config{DiskCachePath: t.TempDir(), DiskCacheSizeMB: 8, DiskReadaheadMB: 1, DiskReadaheadTTLMin: 240, ReadaheadEnabled: true, ReadaheadMaxSegments: 1, ReadaheadWorkers: 3}, testLogger())
	defer c.Close()
	read := func(start string) {
		w := httptest.NewRecorder()
		if err := c.Stream(context.Background(), src, ModeDisk, 12*chunk, w, start, 1); err != nil {
			t.Fatal(err)
		}
	}
	read("bytes=0-0")
	var sess *readaheadSession
	c.sessionMu.Lock()
	for _, s := range c.sessions {
		sess = s
	}
	c.sessionMu.Unlock()
	if sess == nil || sess.diskKeys == nil {
		t.Fatal("missing disk session")
	}
	wait := func(head int) {
		deadline := time.Now().Add(3 * time.Second)
		for c.diskBufferCount(sess, head, 4) != 4 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if c.diskBufferCount(sess, head, 4) != 4 {
			t.Fatal("disk window did not fill")
		}
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if len(sess.buf) != 0 {
			t.Fatal("disk prefetch retained RAM payloads")
		}
	}
	wait(0)
	c.mu.Lock()
	_, extra := c.diskEntries[sess.diskKeys[5]]
	c.mu.Unlock()
	if extra {
		t.Fatal("prefetched beyond byte window")
	}
	read("bytes=1572864-1572864")
	wait(6)
	if n := c.sweepOnce(time.Now().Add(5 * time.Hour)); n != 0 {
		t.Fatalf("active session evicted %d entries", n)
	}
	sess.cancel()
	c.raWG.Wait()
	c.releaseDiskSession(sess)
	if n := c.sweepOnce(time.Now().Add(3 * time.Hour)); n != 0 {
		t.Fatalf("evicted before TTL: %d", n)
	}
	if n := c.sweepOnce(time.Now().Add(5 * time.Hour)); n == 0 {
		t.Fatal("idle cache was not evicted")
	}
}

func TestDiskReadaheadEvictsInactiveBeforePlaying(t *testing.T) {
	const chunk = 256 * 1024
	c := New(Config{DiskCachePath: t.TempDir(), DiskCacheSizeMB: 1, DiskReadaheadMB: 1}, testLogger())
	defer c.Close()
	playing := &deepSource{newFakeChunkSource("playing", chunk, chunk, chunk, chunk)}
	other := newFakeChunkSource("other", chunk, chunk)
	sess := &readaheadSession{}
	c.initDiskSession(sess, playing, playing.Chunks())
	if end := c.diskWindowEnd(sess, 0); end != 4 {
		t.Fatalf("small disk budget should allow three following chunks, end=%d", end)
	}
	for _, ref := range playing.Chunks()[:3] {
		if _, err := c.GetChunk(context.Background(), playing, ModeDisk, ref); err != nil {
			t.Fatal(err)
		}
	}
	for _, ref := range other.Chunks() {
		if _, err := c.GetChunk(context.Background(), other, ModeDisk, ref); err != nil {
			t.Fatal(err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, key := range sess.diskKeys[:3] {
		if _, ok := c.diskEntries[key]; !ok {
			t.Fatal("playing payload evicted before inactive data")
		}
	}
	if c.diskSizeB > 1024*1024 {
		t.Fatal("disk budget exceeded")
	}
}

func TestDiskReadaheadRetentionSurvivesRestart(t *testing.T) {
	cfg := Config{DiskCachePath: t.TempDir(), DiskReadaheadMB: 1, DiskReadaheadTTLMin: 240}
	src := &deepSource{newFakeChunkSource("restart", 100)}
	c := New(cfg, testLogger())
	if _, err := c.GetChunk(context.Background(), src, ModeDisk, src.Chunks()[0]); err != nil {
		t.Fatal(err)
	}
	c.Close()
	restored := New(cfg, testLogger())
	defer restored.Close()
	if n := restored.sweepOnce(time.Now().Add(3 * time.Hour)); n != 0 {
		t.Fatalf("restored playback payload expired too early: %d", n)
	}
	if n := restored.sweepOnce(time.Now().Add(5 * time.Hour)); n != 1 {
		t.Fatalf("restored playback payload should expire: %d", n)
	}
}
