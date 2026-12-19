package prowlarr

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

// fakeIndexers: 1 TV-only, 2 audio via a subcategory, 3 books, 4 disabled
// audio, 5 DH's own indexer (audio caps), 6 audio carrying tag 7.
const fakeIndexers = `[
 {"id":1,"name":"tv","enable":true,"tags":[],"capabilities":{"categories":[{"id":5000,"subCategories":[{"id":5040}]}]}},
 {"id":2,"name":"music","enable":true,"tags":[],"capabilities":{"categories":[{"id":8000,"subCategories":[{"id":3040}]}]}},
 {"id":3,"name":"books","enable":true,"tags":[],"capabilities":{"categories":[{"id":7000}]}},
 {"id":4,"name":"off","enable":false,"tags":[7],"capabilities":{"categories":[{"id":3000}]}},
 {"id":5,"name":"dh","enable":true,"tags":[7],"fields":[{"name":"baseUrl","value":"http://darkharrbor:8381/torznab"}],"capabilities":{"categories":[{"id":3000}]}},
 {"id":6,"name":"tagged","enable":true,"tags":[7],"capabilities":{"categories":[{"id":5000}]}}
]`

func fakeProwlarr(t *testing.T) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/indexer":
			_, _ = io.WriteString(w, fakeIndexers)
		case "/api/v1/tag":
			_, _ = io.WriteString(w, `[{"id":7,"label":"DarkHarrbor-Media"}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "k", "test", time.Second, nil)
}

func TestMediaIndexerIDs(t *testing.T) {
	const self = "http://darkharrbor:8381"
	cases := []struct {
		name      string
		allowlist []int
		tag       string
		family    int
		want      []int
	}{
		{"allowlist verbatim", []int{9, 8}, "darkharrbor-media", CatAudio, []int{9, 8}},
		{"allowlist never keeps DH", []int{5, 2}, "", CatAudio, []int{2}},
		{"allowlist of only DH searches nothing", []int{5}, "", CatAudio, []int{}},
		{"audio by caps skips tv, disabled and DH", nil, "", CatAudio, []int{2}},
		{"books by caps", nil, "", CatBooks, []int{3}},
		{"tag is case-insensitive, enabled only, never DH", nil, "darkharrbor-media", CatAudio, []int{6}},
	}
	for _, c := range cases {
		got, err := fakeProwlarr(t).MediaIndexerIDs(context.Background(), self, c.allowlist, c.tag, c.family)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v err %v, want %v", c.name, got, err, c.want)
		}
	}
}

func TestMediaIndexerIDsAllowlistWithoutSelfURLIsVerbatim(t *testing.T) {
	got, err := fakeProwlarr(t).MediaIndexerIDs(context.Background(), "", []int{5, 2}, "", CatAudio)
	if err != nil || !reflect.DeepEqual(got, []int{5, 2}) {
		t.Fatalf("got %v err %v, want [5 2]", got, err)
	}
}

func TestMediaIndexerIDsMissingTagSearchesNothing(t *testing.T) {
	got, err := fakeProwlarr(t).MediaIndexerIDs(context.Background(), "", nil, "no-such-tag", CatAudio)
	if !errors.Is(err, ErrMediaTagNotFound) || got != nil {
		t.Fatalf("got %v err %v, want ErrMediaTagNotFound", got, err)
	}
}

func TestMediaCandidates(t *testing.T) {
	got, err := fakeProwlarr(t).MediaCandidates(context.Background(), "http://darkharrbor:8381", 7)
	want := []MediaCandidate{{ID: 2, Name: "music"}, {ID: 3, Name: "books"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v err %v, want %+v", got, err, want)
	}
}

func TestMediaFamily(t *testing.T) {
	for cat, want := range map[int]int{3000: 3000, 3030: 3000, 3999: 3000, 7020: 7000, 5040: 0, 2000: 0, 8000: 0} {
		if got := MediaFamily(cat); got != want {
			t.Errorf("MediaFamily(%d) = %d, want %d", cat, got, want)
		}
	}
}
