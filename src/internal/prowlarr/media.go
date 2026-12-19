package prowlarr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/darkharrbor/darkharrbor/internal/outcome"
)

// Newznab category families for the music lane (D-191, NEXT #2654). Each
// family root covers its subcategories (Audio 3000 covers MP3 3010,
// Audiobook 3030 and Lossless 3040; Books 7000 covers EBook 7020).
const (
	CatAudio     = 3000
	CatAudioMP3  = 3010
	CatAudiobook = 3030
	CatLossless  = 3040
	CatBooks     = 7000
	CatEBook     = 7020
)

// ErrMediaTagNotFound means the configured Prowlarr tag label does not exist.
// A configured tag is a deliberate restriction, so DH searches nothing rather
// than widening the music search to every indexer.
var ErrMediaTagNotFound = errors.New("prowlarr media tag not found")

// MediaFamily returns the family root (3000 or 7000) a category belongs to,
// or 0 for any other category.
func MediaFamily(cat int) int {
	switch {
	case cat >= 3000 && cat < 4000:
		return CatAudio
	case cat >= 7000 && cat < 8000:
		return CatBooks
	default:
		return 0
	}
}

// Tag is one Prowlarr tag.
type Tag struct {
	ID    int    `json:"id"`
	Label string `json:"label"`
}

// Tags lists Prowlarr's tags.
func (c *Client) Tags(ctx context.Context) ([]Tag, error) {
	body, status, err := c.do(ctx, "/api/v1/tag")
	if err != nil {
		return nil, fmt.Errorf("prowlarr tags: %w", err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("prowlarr tags status %d", status)
	}
	var tags []Tag
	if err := json.Unmarshal(body, &tags); err != nil {
		return nil, fmt.Errorf("prowlarr tags decode: %w", err)
	}
	return tags, nil
}

// FindTag returns the ID of the tag whose label matches (case-insensitive).
func FindTag(tags []Tag, label string) (int, bool) {
	label = strings.TrimSpace(label)
	for _, t := range tags {
		if strings.EqualFold(strings.TrimSpace(t.Label), label) {
			return t.ID, true
		}
	}
	return 0, false
}

// MediaIndexerIDs resolves the indexers for a music or book search, never
// DH's own indexer (loop-safety) and never a disabled one:
//   - allowlist non-empty: returned in order, like FanoutIndexerIDs, except
//     DH's own indexer when selfBaseURL is set (an explicit ID never makes
//     the lane search its own feed);
//   - tagLabel set: enabled indexers carrying that Prowlarr tag;
//   - otherwise: enabled indexers whose capabilities list a category of the
//     requested family, so TV/movie-only indexers are not queried.
func (c *Client) MediaIndexerIDs(ctx context.Context, selfBaseURL string, allowlist []int, tagLabel string, family int) ([]int, error) {
	selfHost := hostOf(selfBaseURL)
	if len(allowlist) > 0 && selfHost == "" {
		return allowlist, nil
	}
	idxs, err := c.indexers(ctx)
	if err != nil {
		return nil, outcome.Transient(err)
	}
	if len(allowlist) > 0 {
		self := map[int]bool{}
		for _, ix := range idxs {
			if ix.matchesHost(selfHost) {
				self[ix.ID] = true
			}
		}
		out := make([]int, 0, len(allowlist))
		for _, id := range allowlist {
			if !self[id] {
				out = append(out, id)
			}
		}
		return out, nil
	}
	tagID := 0
	if strings.TrimSpace(tagLabel) != "" {
		tags, err := c.Tags(ctx)
		if err != nil {
			return nil, outcome.Transient(err)
		}
		id, ok := FindTag(tags, tagLabel)
		if !ok {
			return nil, ErrMediaTagNotFound
		}
		tagID = id
	}
	out := make([]int, 0, len(idxs))
	for _, ix := range idxs {
		if !ix.Enable || (selfHost != "" && ix.matchesHost(selfHost)) {
			continue
		}
		if tagID != 0 {
			if ix.hasTag(tagID) {
				out = append(out, ix.ID)
			}
			continue
		}
		if ix.carriesFamily(family) {
			out = append(out, ix.ID)
		}
	}
	return out, nil
}

// MediaCandidate is an enabled indexer (not DH) that carries music or book
// categories, as used to seed the media tag.
type MediaCandidate struct {
	ID     int
	Name   string
	Tagged bool
}

// MediaCandidates lists enabled indexers, except DH's own, whose capabilities
// carry audio or book categories. Tagged reports whether tagID is already set.
func (c *Client) MediaCandidates(ctx context.Context, selfBaseURL string, tagID int) ([]MediaCandidate, error) {
	idxs, err := c.indexers(ctx)
	if err != nil {
		return nil, err
	}
	selfHost := hostOf(selfBaseURL)
	var out []MediaCandidate
	for _, ix := range idxs {
		if !ix.Enable || (selfHost != "" && ix.matchesHost(selfHost)) {
			continue
		}
		if ix.carriesFamily(CatAudio) || ix.carriesFamily(CatBooks) {
			out = append(out, MediaCandidate{ID: ix.ID, Name: ix.Name, Tagged: ix.hasTag(tagID)})
		}
	}
	return out, nil
}

// TagInUse reports whether any indexer, enabled or not, carries tagID.
func (c *Client) TagInUse(ctx context.Context, tagID int) (bool, error) {
	idxs, err := c.indexers(ctx)
	if err != nil {
		return false, err
	}
	for _, ix := range idxs {
		if ix.hasTag(tagID) {
			return true, nil
		}
	}
	return false, nil
}

func (ix indexer) hasTag(id int) bool {
	for _, t := range ix.Tags {
		if t == id {
			return true
		}
	}
	return false
}

func (ix indexer) carriesFamily(family int) bool {
	if family == 0 {
		return false
	}
	var walk func([]indexerCategory) bool
	walk = func(cats []indexerCategory) bool {
		for _, cat := range cats {
			if MediaFamily(cat.ID) == family || walk(cat.SubCategories) {
				return true
			}
		}
		return false
	}
	return walk(ix.Capabilities.Categories)
}
