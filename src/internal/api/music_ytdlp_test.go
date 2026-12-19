package api

import (
	"net/http"
	"net/http/httptest"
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
