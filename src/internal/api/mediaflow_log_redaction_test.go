package api

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// Regression (REVIEW #9603): the upstream error-status WARN logged the first
// two destination path segments, which addon URLs use for API keys
// (https://addon.example/<key>/stream/...). Only the host and a segment
// count may be logged.
func TestMediaFlowUpstreamErrorLogOmitsPathSecrets(t *testing.T) {
	marker := strings.Repeat("Q", 12) + "-addonkey"
	for _, path := range []string{"/" + marker + "/stream/movie", "/stream/" + marker + "/movie"} {
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusForbidden)
		}))
		var logs bytes.Buffer
		s := newMediaFlowTestServer(origin.Client())
		s.log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		generated := generateMediaFlowURL(t, s, mediaFlowURLRequest{DestinationURL: origin.URL + path})
		u, err := url.Parse(generated)
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		s.handleMediaFlowStream(rec, httptest.NewRequest(http.MethodGet, u.RequestURI(), nil))
		origin.Close()
		out := logs.String()
		if !strings.Contains(out, "mediaflow upstream returned error status") {
			t.Fatalf("path %s: expected error-status log, got %q", path, out)
		}
		if strings.Contains(out, marker) {
			t.Fatalf("path %s: log leaks path secret: %q", path, out)
		}
		if !strings.Contains(out, "destination_path_segments=3") {
			t.Fatalf("path %s: want segment count 3 in log, got %q", path, out)
		}
	}
}

func TestMediaFlowDestinationPathSegments(t *testing.T) {
	for raw, want := range map[string]int{
		"https://a.example":               0,
		"https://a.example/":              0,
		"https://a.example/k/stream/m":    3,
		"https://a.example/one?token=xyz": 1,
		"://bad":                          0,
	} {
		if got := mediaFlowDestinationPathSegments(raw); got != want {
			t.Errorf("%q: got %d want %d", raw, got, want)
		}
	}
}
