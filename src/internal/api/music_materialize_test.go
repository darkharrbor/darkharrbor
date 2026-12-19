package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/darkharrbor/darkharrbor/internal/config"
	"github.com/darkharrbor/darkharrbor/internal/materialize"
	"github.com/darkharrbor/darkharrbor/internal/provider"
)

func TestMusicMaterializeYouTubeNeedsExactlyOneTrack(t *testing.T) {
	cfg := &config.Config{}
	cfg.Data.Root = t.TempDir()
	s := &Server{cfg: cfg}
	track := `{"artist":"Artist","title":"Song","duration_seconds":10}`
	for _, tracks := range []string{"", track + "," + track} {
		body := `{"id":"release","kind":"album","youtube_url":"abcdefghijk","tracks":[` + tracks + `]}`
		res := httptest.NewRecorder()
		s.handleMusicMaterialize(res, httptest.NewRequest(http.MethodPost, "/api/v1/music/materialize", strings.NewReader(body)))
		if res.Code != http.StatusBadRequest {
			t.Fatalf("tracks=[%s] status=%d", tracks, res.Code)
		}
	}
}

func TestMusicNZBName(t *testing.T) {
	for _, tc := range []struct {
		kind, subject, want string
	}{
		{"album", `[01/12] - "01 - Song.flac" yEnc (1/30)`, "01 - Song.flac"},
		{"album", `01-song.flac yEnc (1/30)`, "01-song.flac"},
		{"album", `Release [02/12] - 02-song.mp3 (1/9)`, "02-song.mp3"},
		{"album", `Release [03/12] - [cover.jpg] yEnc (1/1)`, "cover.jpg"},
		{"album", `release.part01.rar yEnc (1/90)`, "release.part01.rar"},
		{"album", `"release.nfo" yEnc (1/1)`, ""},
		{"album", `"../escape.flac" yEnc (1/1)`, ""},
		{"album", `release.nfo yEnc (1/1)`, ""},
		{"ebook", `book.epub yEnc (1/3)`, "book.epub"},
		{"ebook", `song.flac yEnc (1/3)`, ""},
	} {
		got, ok := musicNZBName(tc.kind, tc.subject)
		if got != tc.want || ok != (tc.want != "") {
			t.Errorf("musicNZBName(%q, %q) = %q, %v; want %q", tc.kind, tc.subject, got, ok, tc.want)
		}
	}
}

func TestFetchMusicNZBFailsWithoutNamedFiles(t *testing.T) {
	nzb := `<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="p" date="1" subject="release.nfo yEnc (1/1)">
    <groups><group>alt.binaries.example</group></groups>
    <segments><segment bytes="100" number="1">a@example</segment></segments>
  </file>
</nzb>`
	s := &Server{}
	req := musicMaterializeRequest{Request: materialize.Request{ID: "release", Kind: "album"}}
	err := s.fetchMusicNZB(t.Context(), req, t.TempDir(), []byte(nzb))
	if err == nil || !strings.Contains(err.Error(), "no named files") {
		t.Fatalf("err = %v", err)
	}
}

func TestFetchMusicTorrentTriesNextLaneWhenNotReady(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	files := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("audio"))
	}))
	defer files.Close()
	ready := &provider.TaskStatus{DownloadReady: true, Files: []provider.RemoteFile{{FileID: "7", Name: "song.flac", Size: 5}}}
	for name, first := range map[string]*altFakeProvider{
		"poll error": {pollErr: errors.New("poll failed")},
		"not ready":  {pollStatus: &provider.TaskStatus{DownloadReady: false}},
	} {
		t.Run(name, func(t *testing.T) {
			first.name, first.caps = "first", provider.Capabilities{CacheOracle: true}
			first.checkCachedResult = &provider.CheckCachedResult{Cached: true}
			first.submitResp = &provider.CreateTaskResponse{RemoteID: "a"}
			second := &altFakeProvider{name: "second", caps: provider.Capabilities{CacheOracle: true},
				checkCachedResult: &provider.CheckCachedResult{Cached: true},
				submitResp:        &provider.CreateTaskResponse{RemoteID: "b"},
				pollStatus:        ready, dlURL: files.URL}
			s := &Server{
				lanes:       []ProviderLane{{Prov: first}, {Prov: second}},
				magnetCache: map[string]magnetEntry{hash: {magnet: "magnet:?xt=urn:btih:" + hash}},
			}
			dir := t.TempDir()
			req := musicMaterializeRequest{Request: materialize.Request{ID: "release", Kind: "album"}, InfoHash: hash}
			if err := s.fetchMusicTorrent(t.Context(), req, dir); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(filepath.Join(dir, "song.flac")); err != nil || string(got) != "audio" {
				t.Fatalf("file=%q err=%v", got, err)
			}
			if second.dlFileIDSeen != "7" || first.dlCalls != 0 {
				t.Fatalf("second file=%q first downloads=%d", second.dlFileIDSeen, first.dlCalls)
			}
		})
	}
}

func TestFetchMusicTorrentReportsLastLaneError(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	only := &altFakeProvider{name: "only", caps: provider.Capabilities{CacheOracle: true},
		checkCachedResult: &provider.CheckCachedResult{Cached: true},
		submitResp:        &provider.CreateTaskResponse{RemoteID: "a"},
		pollStatus:        &provider.TaskStatus{}}
	s := &Server{
		lanes:       []ProviderLane{{Prov: only}},
		magnetCache: map[string]magnetEntry{hash: {magnet: "magnet:?xt=urn:btih:" + hash}},
	}
	req := musicMaterializeRequest{Request: materialize.Request{ID: "release", Kind: "album"}, InfoHash: hash}
	if err := s.fetchMusicTorrent(t.Context(), req, t.TempDir()); err == nil || !strings.Contains(err.Error(), "not ready") {
		t.Fatalf("err = %v", err)
	}
}
