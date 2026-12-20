package rangecache

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
)

// NEXT #10052: a disk read error must evict the unreadable entry even when a
// concurrent lastUsed/deepReadAhead update (markDeepLocked) rewrote the index
// entry during the unlocked read, so the next fetch rewrites the file.
func TestDiskReadErrorEvictsDespiteConcurrentMarkDeep(t *testing.T) {
	src := &deepSource{newFakeChunkSource("evict-race", 4096)}
	ref := src.Chunks()[0]
	c := New(Config{DiskCachePath: t.TempDir(), DiskCacheSizeMB: 8, DiskReadaheadMB: 1}, testLogger())
	defer c.Close()
	ctx := context.Background()
	if _, err := c.GetChunk(ctx, src, ModeDisk, ref); err != nil {
		t.Fatal(err)
	}
	key := c.payloadKey(src, ref)
	c.mu.Lock()
	path := c.diskEntries[key].path
	c.mu.Unlock()
	if err := os.WriteFile(path, []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}

	errUnreadable := errors.New("unreadable")
	c.readFile = func(string) ([]byte, error) {
		c.mu.Lock()
		entry := c.diskEntries[key]
		c.markDeepLocked(&entry)
		c.diskEntries[key] = entry
		c.mu.Unlock()
		return nil, errUnreadable
	}
	data, hit, err := c.readDiskEntry(ctx, src, ref, key, false)
	if hit || err != nil || data != nil {
		t.Fatalf("read error should miss: hit=%v err=%v", hit, err)
	}
	c.mu.Lock()
	_, still := c.diskEntries[key]
	size := c.diskSizeB
	c.mu.Unlock()
	if still {
		t.Fatal("unreadable entry stayed indexed after concurrent markDeepLocked")
	}
	if size != 0 {
		t.Fatalf("diskSizeB = %d after eviction, want 0", size)
	}

	c.readFile = nil
	if _, err := c.GetChunk(ctx, src, ModeDisk, ref); err != nil {
		t.Fatal(err)
	}
	if n := src.fetches[0]; n != 2 {
		t.Fatalf("upstream fetches = %d, want 2 (re-fetch after eviction)", n)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, src.data[0]) {
		t.Fatal("persist kept the corrupt file instead of rewriting it")
	}
}

// A read error must not evict an entry that was replaced by a fresh write
// (new gen) during the unlocked read: that file is a different, good file.
func TestDiskReadErrorKeepsRewrittenEntry(t *testing.T) {
	src := newFakeChunkSource("evict-rewrite", 4096)
	ref := src.Chunks()[0]
	c := New(Config{DiskCachePath: t.TempDir(), DiskCacheSizeMB: 8}, testLogger())
	defer c.Close()
	ctx := context.Background()
	if _, err := c.GetChunk(ctx, src, ModeDisk, ref); err != nil {
		t.Fatal(err)
	}
	key := c.payloadKey(src, ref)
	var rewrittenGen uint64
	c.readFile = func(string) ([]byte, error) {
		c.mu.Lock()
		entry := c.diskEntries[key]
		entry.gen = c.nextDiskGenLocked()
		rewrittenGen = entry.gen
		c.diskEntries[key] = entry
		c.mu.Unlock()
		return nil, errors.New("unreadable")
	}
	if _, hit, _ := c.readDiskEntry(ctx, src, ref, key, false); hit {
		t.Fatal("read error should miss")
	}
	c.mu.Lock()
	entry, still := c.diskEntries[key]
	c.mu.Unlock()
	if !still || entry.gen != rewrittenGen {
		t.Fatal("read error evicted an entry rewritten during the read")
	}
	if _, err := os.Stat(entry.path); err != nil {
		t.Fatalf("rewritten file removed: %v", err)
	}
}
