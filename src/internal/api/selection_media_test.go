package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/config"
	"github.com/darkharrbor/darkharrbor/internal/prowlarr"
)

func TestMediaSearchTypeFromCats(t *testing.T) {
	cases := map[string]string{
		"3000":          searchTypeMusic,
		"3010,3040":     searchTypeMusic,
		"3030":          searchTypeMusic,
		"7000,7020":     searchTypeBook,
		"5000,5040":     "",
		"2000":          "",
		"5000,3000":     "", // any TV/movie category keeps the old routing
		"3000,2040":     "",
		"":              "",
		"junk, 3000 ,x": searchTypeMusic,
		"8000":          "",
		// Mixed audio and book: always the music lane, whatever the order.
		"3000,7020":      searchTypeMusic,
		"7020,3000":      searchTypeMusic,
		"7000,3030,7020": searchTypeMusic,
		"7020,3000,5000": "",
	}
	for cat, want := range cases {
		if got := mediaSearchTypeFromCats(cat); got != want {
			t.Errorf("mediaSearchTypeFromCats(%q) = %q, want %q", cat, got, want)
		}
	}
}

func TestRequestedMediaCategories(t *testing.T) {
	cases := []struct {
		cat    string
		family int
		want   []int
	}{
		{"", prowlarr.CatAudio, []int{3000}},
		{"3040,3010,3040", prowlarr.CatAudio, []int{3040, 3010}},
		{"3020,5000", prowlarr.CatAudio, []int{3000}}, // unsupported only => family root
		{"7020", prowlarr.CatBooks, []int{7020}},
		{"3030", prowlarr.CatBooks, []int{7000}},
		{"7020,3000", prowlarr.CatAudio, []int{3000}}, // mixed: book categories dropped
	}
	for _, c := range cases {
		if got := requestedMediaCategories(c.cat, c.family); !reflect.DeepEqual(got, c.want) {
			t.Errorf("requestedMediaCategories(%q, %d) = %v, want %v", c.cat, c.family, got, c.want)
		}
	}
}

type mediaFakeProwlarr struct {
	mu       sync.Mutex
	searches []url.Values
	response string
}

func (f *mediaFakeProwlarr) serve(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/api/v1/indexer":
		_, _ = io.WriteString(w, `[
		 {"id":1,"name":"tv","enable":true,"capabilities":{"categories":[{"id":5000}]}},
		 {"id":2,"name":"music","enable":true,"capabilities":{"categories":[{"id":3000}]}},
		 {"id":3,"name":"books","enable":true,"capabilities":{"categories":[{"id":7000}]}},
		 {"id":4,"name":"tagged","enable":true,"tags":[9],"capabilities":{"categories":[{"id":3000}]}}
		]`)
	case "/api/v1/tag":
		_, _ = io.WriteString(w, `[{"id":9,"label":"darkharrbor-media"}]`)
	case "/api/v1/search":
		f.mu.Lock()
		f.searches = append(f.searches, r.URL.Query())
		f.mu.Unlock()
		if f.response != "" {
			_, _ = io.WriteString(w, f.response)
			return
		}
		_, _ = io.WriteString(w, `[
		 {"title":"Bill.Withers-Just.As.I.Am-FLAC","guid":"g1","downloadUrl":"https://example.invalid/a.nzb","protocol":"usenet","size":300000000,"categories":[{"id":3040}]},
		 {"title":"Some.Show.S01E01.1080p","guid":"g2","downloadUrl":"https://example.invalid/b.nzb","protocol":"usenet","size":900000000,"categories":[{"id":5040}]}
		]`)
	default:
		http.NotFound(w, r)
	}
}

func newMediaServer(t *testing.T) (*Server, *mediaFakeProwlarr) {
	t.Helper()
	f := &mediaFakeProwlarr{}
	origin := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(origin.Close)
	cfg := &config.Config{}
	cfg.Server.BaseURL = "http://darkharrbor.invalid"
	cfg.Prowlarr.BaseURL = origin.URL
	cfg.Prowlarr.APIKey = "k"
	cfg.Routing.Preference = []string{config.LaneNNTPNZB}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return &Server{
		cfg: cfg, log: log,
		prowlarr:     prowlarr.New(origin.URL, "k", "test", time.Second, log),
		torznabCache: make(map[string]torznabCacheEntry),
		magnetCache:  make(map[string]magnetEntry),
	}, f
}

func TestTorznabMusicSearchUsesMediaIndexersOnly(t *testing.T) {
	s, f := newMediaServer(t)
	rec := httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet,
		"/torznab/usenet-only/api?t=music&artist=Bill+Withers&album=Just+As+I+Am&cat=3040", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if len(f.searches) != 1 {
		t.Fatalf("searches = %d, want 1", len(f.searches))
	}
	got := f.searches[0]
	if got.Get("query") != "Bill Withers Just As I Am" || got.Get("type") != "search" ||
		!reflect.DeepEqual(got["categories"], []string{"3040"}) || !reflect.DeepEqual(got["indexerIds"], []string{"2", "4"}) {
		t.Fatalf("prowlarr search = %v", got)
	}
	body := rec.Body.String()
	if strings.Count(body, "<item>") != 1 || !strings.Contains(body, "Bill.Withers-Just.As.I.Am-FLAC") || strings.Contains(body, "Some.Show") {
		t.Fatalf("feed should hold only the audio release: %s", body)
	}
	if !strings.Contains(body, `value="3040"`) {
		t.Fatalf("feed item lacks category 3040: %s", body)
	}
}

func TestTorznabGenericBookSearchRoutesToBookIndexers(t *testing.T) {
	s, f := newMediaServer(t)
	rec := httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet, "/torznab/usenet-only/api?t=search&q=dune&cat=7000,7020", nil))
	if len(f.searches) != 1 || !reflect.DeepEqual(f.searches[0]["indexerIds"], []string{"3"}) ||
		!reflect.DeepEqual(f.searches[0]["categories"], []string{"7000", "7020"}) {
		t.Fatalf("book search = %v", f.searches)
	}
}

func TestTorznabMediaMissingTagSearchesNothing(t *testing.T) {
	s, f := newMediaServer(t)
	s.cfg.Prowlarr.MediaTag = "absent"
	rec := httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet, "/torznab/api?t=music&q=x", nil))
	if len(f.searches) != 0 || strings.Contains(rec.Body.String(), "<item>") {
		t.Fatalf("configured tag that cannot be resolved must search nothing: searches=%v body=%s", f.searches, rec.Body.String())
	}
}

func TestTorznabTVSearchUnchangedByMediaLane(t *testing.T) {
	s, f := newMediaServer(t)
	s.cfg.Prowlarr.MediaIndexerIDs = []int{2}
	s.cfg.Prowlarr.MediaTag = "darkharrbor-media"
	rec := httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet, "/torznab/usenet-only/api?t=search&q=some+show&cat=5000,3000", nil))
	if len(f.searches) != 1 {
		t.Fatalf("searches = %d", len(f.searches))
	}
	got := f.searches[0]
	if !reflect.DeepEqual(got["categories"], []string{"5000"}) || !reflect.DeepEqual(got["indexerIds"], []string{"1", "2", "3", "4"}) {
		t.Fatalf("tv search changed: %v", got)
	}
}

func TestTorznabMusicWindowSentinelAndCaps(t *testing.T) {
	s, f := newMediaServer(t)
	rec := httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet, "/torznab/usenet-only/api?t=music&cat=3000", nil))
	if len(f.searches) != 0 || !strings.Contains(rec.Body.String(), "DarkHarrbor.Feed.Sentinel.Usenet") || !strings.Contains(rec.Body.String(), `value="3000"`) {
		t.Fatalf("music window fetch: searches=%d body=%s", len(f.searches), rec.Body.String())
	}
	if isRSSWindowQuery(mustParseQuery("t=music&artist=x")) || isRSSWindowQuery(mustParseQuery("t=book&author=x")) {
		t.Fatal("artist/author queries are targeted searches, not window fetches")
	}

	rec = httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet, "/torznab/api?t=caps", nil))
	caps := rec.Body.String()
	for _, want := range []string{`<music-search available="yes" supportedParams="q,artist,album">`,
		`<book-search available="yes" supportedParams="q,author,title">`, `id="3030"`, `id="7020"`, `id="5040"`} {
		if !strings.Contains(caps, want) {
			t.Errorf("caps lacks %s: %s", want, caps)
		}
	}
}

func TestTorznabMusicSearchUsesConfiguredTag(t *testing.T) {
	s, f := newMediaServer(t)
	s.cfg.Prowlarr.MediaTag = "DarkHarrbor-Media"
	rec := httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet, "/torznab/api?t=music&q=withers", nil))
	if len(f.searches) != 1 || !reflect.DeepEqual(f.searches[0]["indexerIds"], []string{"4"}) ||
		!reflect.DeepEqual(f.searches[0]["categories"], []string{"3000"}) {
		t.Fatalf("tagged music search = %v", f.searches)
	}
}

func TestMediaSearchPrioritizesDrunkenSlug(t *testing.T) {
	s, f := newMediaServer(t)
	f.response = `[
	  {"title":"Newer other source","guid":"other","downloadUrl":"https://example.invalid/other.nzb","protocol":"usenet","indexer":"Other","publishDate":"2026-12-18T12:00:00Z","categories":[{"id":3000}]},
	  {"title":"Older DrunkenSlug release","guid":"slug","downloadUrl":"https://example.invalid/slug.nzb","protocol":"usenet","indexer":"DrunkenSlug","publishDate":"2025-12-18T12:00:00Z","categories":[{"id":3000}]}
	]`
	rec := httptest.NewRecorder()
	s.handleTorznab(rec, httptest.NewRequest(http.MethodGet, "/torznab/usenet-only/api?t=music&q=test", nil))
	body := rec.Body.String()
	slug := strings.Index(body, "Older DrunkenSlug release")
	other := strings.Index(body, "Newer other source")
	if slug < 0 || other < 0 || slug > other {
		t.Fatalf("music source order: %s", body)
	}
}
