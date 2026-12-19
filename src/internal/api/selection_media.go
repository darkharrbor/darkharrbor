package api

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/httpstream"
	"github.com/darkharrbor/darkharrbor/internal/prowlarr"
	"github.com/darkharrbor/darkharrbor/internal/searchbudget"
)

// Music lane search (D-191, NEXT #2654): the music app asks DH for audio,
// audiobook and e-book releases. DH fans the search only to the indexers that
// carry those categories (pinned IDs, the Prowlarr media tag, or capability
// match — see prowlarr.MediaIndexerIDs) and applies the same eligibility
// prefilter as TV and movies.

const (
	searchTypeMusic = "music"
	searchTypeBook  = "book"
)

// mediaCategories are the Newznab categories each media family may request.
var mediaCategories = map[int][]int{
	prowlarr.CatAudio: {prowlarr.CatAudio, prowlarr.CatAudioMP3, prowlarr.CatAudiobook, prowlarr.CatLossless},
	prowlarr.CatBooks: {prowlarr.CatBooks, prowlarr.CatEBook},
}

// mediaTextParams are the query fields joined into one text query per type.
// Text is used because not every indexer has structured audio search
// (DrunkenSlug reports audio-search unavailable, TEST #2397).
var mediaTextParams = map[string][]string{
	searchTypeMusic: {"q", "artist", "album"},
	searchTypeBook:  {"q", "author", "title"},
}

func isMediaSearchType(searchType string) bool {
	return searchType == searchTypeMusic || searchType == searchTypeBook
}

func mediaFamilyOf(searchType string) int {
	if searchType == searchTypeBook {
		return prowlarr.CatBooks
	}
	return prowlarr.CatAudio
}

// mediaSearchTypeFromCats returns "music" or "book" when a generic t=search
// asks only for audio or book categories. Any TV or movie category, or no
// media category, returns "" so the existing TV/movie routing is unchanged.
//
// A request that mixes audio and book categories (cat=3000,7020 or
// cat=7020,3000) is always answered by the music lane, whatever the order:
// one search goes to one family's indexers, the audio family already holds
// audiobooks (3030), and requestedMediaCategories then drops the book
// categories. Clients that want e-books ask t=book or book categories only.
func mediaSearchTypeFromCats(cat string) string {
	audio, book := false, false
	for _, c := range strings.Split(cat, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(c))
		if err != nil {
			continue
		}
		switch prowlarr.MediaFamily(n) {
		case prowlarr.CatAudio:
			audio = true
		case prowlarr.CatBooks:
			book = true
		default:
			if (n >= 2000 && n < 3000) || (n >= 5000 && n < 6000) {
				return ""
			}
		}
	}
	switch {
	case audio:
		return searchTypeMusic
	case book:
		return searchTypeBook
	}
	return ""
}

// requestedMediaCategories keeps the requested categories that belong to the
// family's supported list, in request order; none requested => the family root.
func requestedMediaCategories(cat string, family int) []int {
	allowed := map[int]bool{}
	for _, c := range mediaCategories[family] {
		allowed[c] = true
	}
	var out []int
	seen := map[int]bool{}
	for _, c := range strings.Split(cat, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(c))
		if err != nil || !allowed[n] || seen[n] {
			continue
		}
		seen[n] = true
		out = append(out, n)
	}
	if len(out) == 0 {
		return []int{family}
	}
	return out
}

func mediaQueryText(q url.Values, searchType string) string {
	var parts []string
	for _, k := range mediaTextParams[searchType] {
		if v := strings.Join(strings.Fields(q.Get(k)), " "); v != "" {
			parts = append(parts, v)
		}
	}
	return strings.Join(parts, " ")
}

// inMediaFamily reports whether a release belongs to the family. A release that
// lists no categories is kept: Prowlarr already filtered by category.
func inMediaFamily(rel prowlarr.Release, family int) bool {
	if len(rel.Categories) == 0 {
		return true
	}
	for _, c := range rel.Categories {
		if prowlarr.MediaFamily(c.ID) == family {
			return true
		}
	}
	return false
}

func (s *Server) mediaSelectionSearch(r *http.Request, q url.Values, searchType string) selectionSearchResult {
	ctx := r.Context()
	family := mediaFamilyOf(searchType)
	text := mediaQueryText(q, searchType)
	if text == "" {
		return selectionSearchResult{outcome: searchbudget.ResultFiltered}
	}
	cats := requestedMediaCategories(q.Get("cat"), family)

	indexerIDs, err := s.prowlarr.MediaIndexerIDs(ctx, s.cfg.Server.BaseURL,
		s.cfg.Prowlarr.MediaIndexerIDs, s.cfg.Prowlarr.MediaTag, family)
	if errors.Is(err, prowlarr.ErrMediaTagNotFound) {
		s.log.Warn("selection: configured Prowlarr media tag not found; no music/book indexers",
			"event", "media_tag_missing", "tag", s.cfg.Prowlarr.MediaTag)
		return selectionSearchResult{outcome: searchbudget.ResultFiltered}
	}
	if err != nil {
		s.log.Warn("selection: resolve media indexers failed", "error", httpstream.Sanitize(err))
		return selectionSearchResult{outcome: searchResultForError(err)}
	}
	if len(indexerIDs) == 0 {
		s.log.Debug("selection: no music/book indexers", "type", searchType)
		return selectionSearchResult{outcome: searchbudget.ResultFiltered}
	}

	releases, err := s.prowlarr.Search(ctx, prowlarr.SearchParams{
		Query:      text,
		Type:       "search",
		Categories: cats,
		IndexerIDs: indexerIDs,
		Limit:      200,
	})
	if err != nil {
		s.log.Warn("selection: prowlarr media search failed", "error", httpstream.Sanitize(err))
		return selectionSearchResult{outcome: searchResultForError(err)}
	}
	var torrents, nzbs []prowlarr.Release
	for _, rel := range releases {
		if !inMediaFamily(rel, family) {
			continue
		}
		if rel.IsUsenet() {
			nzbs = append(nzbs, rel)
		} else {
			torrents = append(torrents, rel)
		}
	}
	if len(torrents)+len(nzbs) == 0 {
		return selectionSearchResult{outcome: searchbudget.ResultNoResult}
	}
	category := strconv.Itoa(cats[0])
	pubDate := s.nowUTC().Format(time.RFC1123Z)
	items := s.eligibleTorrents(r, torrents, category, pubDate, 0)
	items = append(items, s.eligibleNZBs(r, nzbs, category, pubDate, 0)...)

	s.log.Info("selection: media search complete",
		"query", text, "type", searchType, "indexers", len(indexerIDs),
		"candidates", len(releases), "eligible", len(items),
	)
	if len(items) == 0 {
		return selectionSearchResult{outcome: searchbudget.ResultFiltered}
	}
	return selectionSearchResult{items: items, outcome: searchbudget.ResultFound}
}

// Music searches prefer the unlimited Usenet source, then other Usenet,
// then cached torrent sources. The YouTube API is the app's final fallback.
func mediaSourcePriority(item torznabItem) int {
	if item.Protocol != "usenet" {
		return 2
	}
	if strings.EqualFold(strings.TrimSpace(item.Indexer), "DrunkenSlug") {
		return 0
	}
	return 1
}
