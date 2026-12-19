package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/ytdlp"
)

// handleMusicYouTubeSearch exposes the unsigned fallback's candidates to the
// music app. The app chooses and verifies a candidate before materialization.
func (s *Server) handleMusicYouTubeSearch(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	if query == "" || len(query) > 512 {
		http.Error(w, "invalid YouTube search query", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	results, err := musicYouTube.Search(ctx, query)
	if errors.Is(err, ytdlp.ErrRateLimited) || errors.Is(err, ytdlp.ErrPaused) {
		w.Header().Set("Retry-After", "3600")
		http.Error(w, "YouTube source paused", http.StatusTooManyRequests)
		return
	}
	if err != nil {
		http.Error(w, "YouTube search unavailable", http.StatusBadGateway)
		return
	}
	if results == nil {
		results = []ytdlp.Candidate{}
	}
	writeJSON(w, http.StatusOK, results)
}
