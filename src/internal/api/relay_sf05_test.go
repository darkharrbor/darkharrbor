package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/provider"
	"github.com/darkharrbor/darkharrbor/internal/store"
)

type probeTorBoxProvider struct{ c02Provider }

func (probeTorBoxProvider) Name() string { return "torbox" }

func (probeTorBoxProvider) RequestDownloadURL(context.Context, *store.Item, string) (string, error) {
	panic("metadata probe attempted TorBox resolve")
}

func (probeTorBoxProvider) Submit(context.Context, *store.Item, provider.SubmitOptions) (*provider.CreateTaskResponse, error) {
	panic("metadata probe attempted TorBox submit")
}

func (probeTorBoxProvider) CheckCached(context.Context, *store.Item) (*provider.CheckCachedResult, error) {
	panic("metadata probe attempted TorBox cache check")
}

func torBoxRelayFixture(t *testing.T) (*Server, *store.Item) {
	t.Helper()
	s := testRelayServer(t, filepath.Join(t.TempDir(), "missing-ffprobe"), 1)
	s.store = newTestStoreForRelay(t)
	s.prov = probeTorBoxProvider{}
	now := time.Now().UTC()
	item := &store.Item{ID: "p1", PublicID: "p1", SourceType: store.SourceTypeTorrent,
		ClientKind: store.ClientKindQBit, Category: "tv", State: store.StateReady,
		SubmissionKey: "p1", DisplayName: "Show.S01", TotalSize: 4, CreatedAt: now, UpdatedAt: now}
	if err := s.store.CreateItem(context.Background(), item); err != nil {
		t.Fatal(err)
	}
	return s, item
}

func requestTorBoxProbe(s *Server) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/stream/p1/0?probe=1", nil)
	req.Header.Set("Range", "bytes=0-3")
	req.SetPathValue("item_id", "p1")
	req.SetPathValue("file_id", "0")
	rec := httptest.NewRecorder()
	s.handleStreamProxy(rec, req)
	return rec
}

func TestTorBoxProbeUsesOnlyGrabResolvedCDN(t *testing.T) {
	s, item := torBoxRelayFixture(t)
	var resolveCalls atomic.Int32
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Range"); got != "bytes=0-3" {
			t.Errorf("upstream range = %q", got)
		}
		w.Header().Set("Content-Range", "bytes 0-3/4")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "data")
	}))
	defer cdn.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resolveCalls.Add(1)
		http.Redirect(w, r, cdn.URL, http.StatusFound)
	}))
	defer api.Close()
	s.cfg.TorBox.BaseURL = api.URL

	for _, cold := range []string{"", api.URL + "/requestdl"} {
		if cold != "" {
			s.cacheResolveEntry(item.ID, "0", cold, "", 4, nil)
		}
		if rec := requestTorBoxProbe(s); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("cold probe: status %d", rec.Code)
		}
		if rec := doProbeRequest(s, relayRequest{URL: "http://darkharrbor:8381/stream/p1/0"}); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("cold relay invoked missing ffprobe: status %d", rec.Code)
		}
	}
	if got := resolveCalls.Load(); got != 0 {
		t.Fatalf("cold probe requested TorBox %d times", got)
	}

	files := []provider.CachedFile{{FileID: "0", Name: "Show.S01E01.mkv", Size: 4, RequestDLURL: api.URL + "/requestdl"}}
	s.PrimeTorBoxProbeURLs(context.Background(), item, files)
	if files[0].RequestDLURL != cdn.URL || resolveCalls.Load() != 1 {
		t.Fatalf("grab did not retain the direct CDN URL")
	}
	for i := 0; i < 2; i++ {
		if rec := requestTorBoxProbe(s); rec.Code != http.StatusPartialContent || rec.Body.String() != "data" {
			t.Fatalf("warm probe status=%d body=%q", rec.Code, rec.Body.String())
		}
	}
	if got := resolveCalls.Load(); got != 1 {
		t.Fatalf("warm probes requested TorBox, total calls = %d", got)
	}
	redirectingCDN := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, api.URL+"/requestdl", http.StatusFound)
	}))
	defer redirectingCDN.Close()
	s.cacheResolveEntry(item.ID, "0", redirectingCDN.URL, "", 4, nil)
	if rec := requestTorBoxProbe(s); rec.Code != http.StatusServiceUnavailable || resolveCalls.Load() != 1 {
		t.Fatalf("probe followed an upstream redirect to TorBox, status=%d calls=%d", rec.Code, resolveCalls.Load())
	}
	got, err := s.store.GetItemByID(context.Background(), item.ID)
	if err != nil || got.LastPlayedAt != nil {
		t.Fatalf("probe marked item played: %v %v", got, err)
	}
}

func TestTorBoxProbeFailureCachedBeforeProviderAccess(t *testing.T) {
	s, item := torBoxRelayFixture(t)
	s.cfg.TorBox.BaseURL = "https://provider.invalid"
	s.cfg.Relay.NegativeTTLMin = 10
	s.cfg.Relay.FFprobeFullPath = writeFakeFFprobe(t, "bad media", 1, 0)
	s.cacheResolveEntry(item.ID, "0", "https://cdn.invalid/video", "", 4, nil)
	req := relayRequest{URL: "http://darkharrbor:8381/stream/p1/0", Args: []string{"-v", "quiet"}}
	assertFailure := func(rec *httptest.ResponseRecorder) {
		t.Helper()
		var resp relayResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || rec.Code != http.StatusOK || resp.ExitCode != 1 || resp.Stdout != "bad media" {
			t.Fatalf("probe response status=%d body=%q err=%v", rec.Code, rec.Body, err)
		}
	}
	assertFailure(doProbeRequest(s, req))
	// The persisted failure survives a lost resolver cache and a missing
	// ffprobe executable. Repeated imports never start another probe.
	s.invalidateResolveEntry(item.ID, "0")
	s.cfg.Relay.FFprobeFullPath = filepath.Join(t.TempDir(), "not-installed")
	assertFailure(doProbeRequest(s, req))
}

func TestTorBoxProbeTransientFailureDoesNotPoisonMediaCache(t *testing.T) {
	s, item := torBoxRelayFixture(t)
	s.cfg.TorBox.BaseURL = "https://provider.invalid"
	s.cfg.Relay.NegativeTTLMin = 10
	for _, status := range []int{http.StatusForbidden, http.StatusServiceUnavailable} {
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		s.cacheResolveEntry(item.ID, "0", origin.URL, "", 4, nil)
		if rec := requestTorBoxProbe(s); rec.Code != status {
			t.Fatalf("stale CDN probe status=%d, want %d", rec.Code, status)
		}
		origin.Close()
		if s.resolveEntryFor(item.ID, "0") != nil {
			t.Fatalf("failed CDN URL remained cached after %d", status)
		}
	}

	// A concurrent playback may replace an expired URL before ffprobe returns
	// its HTTP error. Even with a valid entry now present, that error is not a
	// negative media verdict and must not enter the long-lived cache.
	s.cacheResolveEntry(item.ID, "0", "https://cdn.invalid/replacement", "", 4, nil)
	req := relayRequest{URL: "http://darkharrbor:8381/stream/p1/0"}
	for _, statusLine := range []string{"403 Forbidden", "503 Service Unavailable"} {
		fake := filepath.Join(t.TempDir(), "ffprobe-full")
		if err := os.WriteFile(fake, []byte("#!/bin/sh\nprintf 'HTTP error "+statusLine+"\\n' >&2\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		s.cfg.Relay.FFprobeFullPath = fake
		if rec := doProbeRequest(s, req); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("transient relay status=%d, body=%q", rec.Code, rec.Body)
		}
		if _, _, _, found, err := s.store.GetFileProbeFailure(context.Background(), item.ID, "0", relayArgsKey(req.Args)); err != nil || found {
			t.Fatalf("transport failure populated negative media cache: found=%t err=%v", found, err)
		}
	}
}

func TestParseDavRelayPath(t *testing.T) {
	cases := []struct {
		url  string
		ok   bool
		cat  string
		rel  string
		file string
	}{
		{"http://darkharrbor:8381/dav/tv-modern/Rel.Name/Rel.Name.mkv", true, "tv-modern", "Rel.Name", "Rel.Name.mkv"},
		{"http://darkharrbor:8381/dav/tv/Rel/Some%20File.mkv", true, "tv", "Rel", "Some File.mkv"},
		{"http://darkharrbor:8381/stream/abc/0?tok=x", false, "", "", ""},
		{"http://darkharrbor:8381/dav/", false, "", "", ""},
		{"http://darkharrbor:8381/dav/onlycat/rel", false, "", "", ""},
		{"http://darkharrbor:8381/dav/a//f.mkv", false, "", "", ""},
		{"http://darkharrbor:8381/dav/../etc/passwd", false, "", "", ""},
		{"http://darkharrbor:8381/dav/tv/../secret/f.mkv", false, "", "", ""},
		{"://bad", false, "", "", ""},
	}
	for _, c := range cases {
		cat, rel, file, ok := parseDavRelayPath(c.url)
		if ok != c.ok || cat != c.cat || rel != c.rel || file != c.file {
			t.Fatalf("parseDavRelayPath(%q) = (%q,%q,%q,%v), want (%q,%q,%q,%v)",
				c.url, cat, rel, file, ok, c.cat, c.rel, c.file, c.ok)
		}
	}
}

// FuzzParseDavRelayPath: the parser must never panic and, when it accepts,
// must return three non-empty parts that pass the WebDAV validation.
func FuzzParseDavRelayPath(f *testing.F) {
	f.Add("http://h/dav/a/b/c.mkv")
	f.Add("http://h/dav/../x/y")
	f.Add("/dav/%2e%2e/a/b")
	f.Fuzz(func(t *testing.T, raw string) {
		cat, rel, file, ok := parseDavRelayPath(raw)
		if ok {
			if cat == "" || rel == "" || file == "" {
				t.Fatalf("accepted with empty part: %q -> (%q,%q,%q)", raw, cat, rel, file)
			}
			if !validateWebDAVPathParts([]string{cat, rel, file}) {
				t.Fatalf("accepted parts failing webdav validation: %q", raw)
			}
		}
	})
}
