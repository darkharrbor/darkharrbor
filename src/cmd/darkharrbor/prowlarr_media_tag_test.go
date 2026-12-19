package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/darkharrbor/darkharrbor/internal/config"
)

func TestProwlarrMediaTagNeedsSelectionMode(t *testing.T) {
	var out, errOut bytes.Buffer
	if rc := prowlarrMediaTag(context.Background(), &out, &errOut, &config.Config{}, "", filepath.Join(t.TempDir(), "darkharrbor.conf")); rc != 1 {
		t.Fatalf("rc = %d, want 1", rc)
	}
	if !strings.Contains(errOut.String(), "HARRBOR_PROWLARR_BASE_URL") {
		t.Fatalf("stderr = %q", errOut.String())
	}
}

func TestProwlarrMediaTagExistingTagAndSafeErrors(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/tag":
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `[{"id":4,"label":"darkharrbor-media"}]`)
		case "/api/v1/indexer":
			_, _ = io.WriteString(w, `[{"id":1,"name":"music","enable":true,"tags":[4]}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	cfg := &config.Config{}
	cfg.Prowlarr.BaseURL = srv.URL
	cfg.Prowlarr.APIKey = "k"

	tuningPath := filepath.Join(t.TempDir(), "darkharrbor.conf")
	if err := os.WriteFile(tuningPath, []byte("HARRBOR_LOG_LEVEL=debug\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if rc := prowlarrMediaTag(context.Background(), &out, &errOut, cfg, "", tuningPath); rc != 0 {
		t.Fatalf("rc = %d stderr %q", rc, errOut.String())
	}
	if !strings.Contains(out.String(), "already exists") || !strings.Contains(out.String(), "OK saved HARRBOR_PROWLARR_MEDIA_TAG=darkharrbor-media") {
		t.Fatalf("stdout = %q", out.String())
	}
	// NEXT #9101: the label is saved to the settings file, other keys kept.
	saved, err := config.ReadTuning(tuningPath)
	if err != nil {
		t.Fatal(err)
	}
	if saved["HARRBOR_PROWLARR_MEDIA_TAG"] != "darkharrbor-media" || saved["HARRBOR_LOG_LEVEL"] != "debug" {
		t.Fatalf("saved tuning = %v", saved)
	}

	status = http.StatusInternalServerError
	out.Reset()
	errOut.Reset()
	if rc := prowlarrMediaTag(context.Background(), &out, &errOut, cfg, "", tuningPath); rc != 1 {
		t.Fatalf("rc = %d, want 1", rc)
	}
	if got := errOut.String(); !strings.HasPrefix(got, "prowlarr-media-tag: prowlarr tag list failed;") || strings.Contains(got, srv.URL) {
		t.Fatalf("stderr = %q", got)
	}
}

func TestProwlarrMediaTagRecoveryMessage(t *testing.T) {
	// NEXT #9045: the tag exists on no indexer; the first tag PUT succeeds and
	// the second fails. A re-run would see the tag in use and leave it, so the
	// error must say to finish by hand rather than "re-run to finish".
	failSecond := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/tag":
			_, _ = io.WriteString(w, `[{"id":4,"label":"darkharrbor-media"}]`)
		case r.URL.Path == "/api/v1/indexer":
			_, _ = io.WriteString(w, `[
			 {"id":1,"name":"music","enable":true,"capabilities":{"categories":[{"id":3000}]}},
			 {"id":2,"name":"books","enable":true,"capabilities":{"categories":[{"id":7000}]}}]`)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/indexer/"):
			_, _ = io.WriteString(w, `{"id":1,"tags":[]}`)
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/indexer/2" && failSecond:
			http.Error(w, "secret-body", http.StatusInternalServerError)
		case r.Method == http.MethodPut:
			w.WriteHeader(http.StatusAccepted)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	cfg := &config.Config{}
	cfg.Prowlarr.BaseURL = srv.URL
	cfg.Prowlarr.APIKey = "k"
	cfg.Prowlarr.MediaTag = "darkharrbor-media"

	var out, errOut bytes.Buffer
	if rc := prowlarrMediaTag(context.Background(), &out, &errOut, cfg, "", filepath.Join(t.TempDir(), "darkharrbor.conf")); rc != 1 {
		t.Fatalf("rc = %d, want 1; stdout %q", rc, out.String())
	}
	got := errOut.String()
	for _, want := range []string{"after tagging 1 indexers (music)", "a re-run will not add the rest", `tag "darkharrbor-media" in Prowlarr`} {
		if !strings.Contains(got, want) {
			t.Errorf("stderr %q lacks %q", got, want)
		}
	}
	if strings.Contains(got, "re-run to finish") || strings.Contains(got, "secret-body") {
		t.Errorf("stderr = %q", got)
	}
}

func mediaTagServer(t *testing.T) *config.Config {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/tag":
			_, _ = io.WriteString(w, `[{"id":4,"label":"darkharrbor-media"}]`)
		case "/api/v1/indexer":
			_, _ = io.WriteString(w, `[{"id":1,"name":"music","enable":true,"tags":[4]}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	cfg := &config.Config{}
	cfg.Prowlarr.BaseURL = srv.URL
	cfg.Prowlarr.APIKey = "k"
	return cfg
}

// NEXT #9101: a label DH already uses is not written again.
func TestProwlarrMediaTagAlreadyConfiguredLeavesSettings(t *testing.T) {
	cfg := mediaTagServer(t)
	cfg.Prowlarr.MediaTag = "darkharrbor-media"
	tuningPath := filepath.Join(t.TempDir(), "darkharrbor.conf")
	var out, errOut bytes.Buffer
	if rc := prowlarrMediaTag(context.Background(), &out, &errOut, cfg, "", tuningPath); rc != 0 {
		t.Fatalf("rc = %d stderr %q", rc, errOut.String())
	}
	if strings.Contains(out.String(), "saved") {
		t.Fatalf("stdout = %q", out.String())
	}
	if _, err := os.Stat(tuningPath); !os.IsNotExist(err) {
		t.Fatalf("settings file written: %v", err)
	}
}

// NEXT #9101: a failed save exits 1 and says how to set the tag by hand.
func TestProwlarrMediaTagSaveFailure(t *testing.T) {
	cfg := mediaTagServer(t)
	dir := t.TempDir()
	tuningPath := filepath.Join(dir, "darkharrbor.conf")
	if err := os.Mkdir(tuningPath, 0o755); err != nil { // a folder cannot be replaced by the file
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if rc := prowlarrMediaTag(context.Background(), &out, &errOut, cfg, "", tuningPath); rc != 1 {
		t.Fatalf("rc = %d, want 1; stdout %q", rc, out.String())
	}
	if !strings.Contains(errOut.String(), "set HARRBOR_PROWLARR_MEDIA_TAG=darkharrbor-media by hand") {
		t.Fatalf("stderr = %q", errOut.String())
	}
}
