package arrsetup

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/prowlarr"
)

// DefaultMediaTag is the Prowlarr tag label that holds the indexers DH uses for
// music, audiobook and e-book searches (D-191, NEXT #2654).
const DefaultMediaTag = "darkharrbor-media"

// MediaTagResult reports what EnsureProwlarrMediaTag did.
type MediaTagResult struct {
	TagID   int
	Created bool     // the tag did not exist and was created
	Tagged  []string // indexers the tag was added to (empty: tag left as is)
}

// EnsureProwlarrMediaTag creates the media tag in Prowlarr when it is missing
// and seeds it with every enabled indexer (DH's own excluded) whose
// capabilities carry audio (3000) or book (7000) categories. A tag already on
// any indexer is left exactly as it is: the owner may have removed indexers
// from it on purpose, so a re-run never re-adds them. An existing tag on no
// indexer is seeded like a new one. Safe to re-run, but a run that fails
// after tagging some indexers leaves the tag in use, so a re-run does not add
// the rest; on error the result's Tagged lists what was tagged so the caller
// can say so.
func EnsureProwlarrMediaTag(ctx context.Context, baseURL, apiKey, selfBaseURL, label string) (MediaTagResult, error) {
	label = strings.TrimSpace(label)
	if label == "" {
		label = DefaultMediaTag
	}
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	pc := prowlarr.New(base, apiKey, "darkharrbor", 15*time.Second, nil)
	tags, err := pc.Tags(ctx)
	if err != nil {
		return MediaTagResult{}, fmt.Errorf("prowlarr tag list: %w", err)
	}
	c := &arrClient{baseURL: base, apiKey: apiKey, hc: newHTTPClient()}
	var res MediaTagResult
	if id, ok := prowlarr.FindTag(tags, label); ok {
		// An existing tag on no indexer is seeded: it was made empty (by hand,
		// or by an earlier run that failed before tagging anything).
		inUse, err := pc.TagInUse(ctx, id)
		if err != nil {
			return MediaTagResult{}, fmt.Errorf("prowlarr indexer list: %w", err)
		}
		if inUse {
			return MediaTagResult{TagID: id}, nil
		}
		res.TagID = id
	} else {
		var created prowlarr.Tag
		if err := c.postInto(ctx, "/api/v1/tag", map[string]string{"label": label}, &created); err != nil {
			return MediaTagResult{}, fmt.Errorf("prowlarr tag create: %w", err)
		}
		if created.ID == 0 {
			return MediaTagResult{}, fmt.Errorf("prowlarr tag create: no id returned")
		}
		res = MediaTagResult{TagID: created.ID, Created: true}
	}
	cands, err := pc.MediaCandidates(ctx, selfBaseURL, res.TagID)
	if err != nil {
		return res, fmt.Errorf("prowlarr indexer list: %w", err)
	}
	for _, cand := range cands {
		if cand.Tagged {
			continue
		}
		if err := addIndexerTag(ctx, c, cand.ID, res.TagID); err != nil {
			return res, fmt.Errorf("prowlarr tag indexer %d: %w", cand.ID, err)
		}
		res.Tagged = append(res.Tagged, cand.Name)
	}
	return res, nil
}

// addIndexerTag adds tagID to one indexer, round-tripping the full resource so
// no other setting changes. forceSave skips Prowlarr's indexer test: a tag
// change must not fail because an indexer is briefly unreachable.
func addIndexerTag(ctx context.Context, c *arrClient, indexerID, tagID int) error {
	path := "/api/v1/indexer/" + strconv.Itoa(indexerID)
	var res map[string]interface{}
	if err := c.get(ctx, path, &res); err != nil {
		return err
	}
	var tags []interface{}
	if raw, ok := res["tags"].([]interface{}); ok {
		tags = raw
	}
	for _, t := range tags {
		if n, ok := t.(float64); ok && int(n) == tagID {
			return nil
		}
	}
	res["tags"] = append(tags, tagID)
	return c.put(ctx, path+"?forceSave=true", res)
}
