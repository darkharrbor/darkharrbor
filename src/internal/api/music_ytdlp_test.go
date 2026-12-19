package api

import (
	"github.com/darkharrbor/darkharrbor/internal/config"
	"github.com/darkharrbor/darkharrbor/internal/ytdlp"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMusicYouTubeSearchRejectsInvalidQuery(t *testing.T) {
	s := &Server{}
	for _, query := range []string{"", "%20", strings.Repeat("x", 513)} {
		res := httptest.NewRecorder()
		s.handleMusicYouTubeSearch(res, httptest.NewRequest(http.MethodGet, "/api/v1/music/youtube/search?q="+query, nil))
		if res.Code != http.StatusBadRequest {
			t.Fatalf("invalid query status=%d", res.Code)
		}
	}
}

func TestMusicMaterializeYouTubeRateLimit(t *testing.T) {
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err := os.WriteFile(filepath.Join(bin, "yt-dlp"), []byte("#!/bin/sh\necho 'HTTP Error 429' >&2\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	previous := musicYouTube
	musicYouTube = ytdlp.New()
	t.Cleanup(func() { musicYouTube = previous })
	cfg := &config.Config{}
	cfg.Data.Root = t.TempDir()
	s := &Server{cfg: cfg}
	body := `{"id":"release","kind":"album","youtube_url":"abcdefghijk","tracks":[{"artist":"Artist","title":"Song","duration_seconds":10}]}`
	for i := 0; i < 2; i++ {
		res := httptest.NewRecorder()
		s.handleMusicMaterialize(res, httptest.NewRequest(http.MethodPost, "/api/v1/music/materialize", strings.NewReader(body)))
		if res.Code != http.StatusTooManyRequests || res.Header().Get("Retry-After") != "3600" {
			t.Fatalf("status=%d headers=%v", res.Code, res.Header())
		}
	}
	entries, err := os.ReadDir(filepath.Join(cfg.Data.Root, "music"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("partial publication: %v %v", entries, err)
	}
}
