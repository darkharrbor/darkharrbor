package rangecache

import (
	"os"
	"sort"
	"sync/atomic"
)

func (c *Cache) deepEnabled(src ChunkSource, mode Mode) bool {
	enabled, ok := src.(interface{ DiskReadaheadEnabled() bool })
	return mode == ModeDisk && c.cfg.DiskReadaheadMB > 0 && ok && enabled.DiskReadaheadEnabled()
}

// initDiskSession indexes payloads once, allowing workers and eviction to
// consult the disk index without retaining decoded chunks in memory.
func (c *Cache) initDiskSession(sess *readaheadSession, src ChunkSource, refs []ChunkRef) {
	sess.diskKeys = make([]string, len(refs))
	sess.diskOffsets = make([]int64, len(refs)+1)
	keys := make(map[string]int, len(refs))
	for i, ref := range refs {
		key := c.payloadKey(src, ref)
		sess.diskKeys[i] = key
		sess.diskOffsets[i+1] = sess.diskOffsets[i] + max(ref.Size, 1)
		keys[key] = i
	}
	c.mu.Lock()
	c.deepSessions[sess] = keys
	for key := range keys {
		if entry, ok := c.diskEntries[key]; ok {
			c.markDeepLocked(&entry)
			c.diskEntries[key] = entry
		}
	}
	c.mu.Unlock()
}

// diskWindowEnd is the exclusive ordinal of the byte-based window. Leave
// headroom for demand reads and other cache users under a small disk budget.
func (c *Cache) diskWindowEnd(sess *readaheadSession, head int) int {
	n := len(sess.diskKeys)
	if head >= n-1 {
		return n
	}
	bytes := min(int64(c.cfg.DiskReadaheadMB)*1024*1024, c.cfg.DiskCacheSizeMB*1024*1024*90/100)
	limit := sess.diskOffsets[head+1] + bytes
	return sort.Search(n, func(i int) bool { return sess.diskOffsets[i] >= limit })
}

func (c *Cache) diskBufferCount(sess *readaheadSession, head, limit int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for i := head + 1; i < len(sess.diskKeys) && count < limit; i++ {
		if _, ok := c.diskEntries[sess.diskKeys[i]]; !ok {
			break
		}
		count++
	}
	return count
}

// deepActiveLocked reports whether a payload belongs to a live disk session.
// Caller holds c.mu.
func (c *Cache) deepActiveLocked(key string) bool {
	for _, keys := range c.deepSessions {
		if _, ok := keys[key]; ok {
			return true
		}
	}
	return false
}

// deepWindowLocked distinguishes the current window from older cached
// portions of a still-playing file when the disk budget is exhausted.
func (c *Cache) deepWindowLocked(key string) bool {
	for sess, keys := range c.deepSessions {
		if idx, ok := keys[key]; ok {
			head := int(atomic.LoadInt64(&sess.writePos))
			if idx >= head && idx < c.diskWindowEnd(sess, head) {
				return true
			}
		}
	}
	return false
}

// On idle, give every retained payload its full post-playback TTL.
func (c *Cache) releaseDiskSession(sess *readaheadSession) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.deepSessions[sess] {
		if entry, ok := c.diskEntries[key]; ok {
			c.markDeepLocked(&entry)
			c.diskEntries[key] = entry
		}
	}
	delete(c.deepSessions, sess)
}

// The marker records the retention policy and last playback time across
// orderly restarts. Like the pinned marker, it contains no payload data.
func deepMarkerPath(path string) string { return path + ".deep" }

func (c *Cache) markDeepLocked(entry *diskEntry) {
	entry.deepReadAhead = true
	entry.lastUsed = c.now()
	path := deepMarkerPath(entry.path)
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		c.log.Warn("rangecache: disk read-ahead marker write failed", "err", err)
		return
	}
	if err := os.Chtimes(path, entry.lastUsed, entry.lastUsed); err != nil {
		c.log.Warn("rangecache: disk read-ahead marker time update failed", "err", err)
	}
}
