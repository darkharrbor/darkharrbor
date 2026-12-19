package arrsetup

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
)

type fakeTagProwlarr struct {
	mu       sync.Mutex
	tags     string
	posts    []string
	puts     map[string]map[string]interface{}
	putQuery map[string]string
}

func (f *fakeTagProwlarr) handler(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tag":
		_, _ = io.WriteString(w, f.tags)
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tag":
		body, _ := io.ReadAll(r.Body)
		f.posts = append(f.posts, string(body))
		_, _ = io.WriteString(w, `{"id":12,"label":"darkharrbor-media"}`)
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/indexer":
		_, _ = io.WriteString(w, `[
		 {"id":1,"name":"tv","enable":true,"capabilities":{"categories":[{"id":5000}]}},
		 {"id":2,"name":"music","enable":true,"tags":[3],"capabilities":{"categories":[{"id":3000}]}},
		 {"id":3,"name":"books","enable":true,"capabilities":{"categories":[{"id":7000,"subCategories":[{"id":7020}]}]}},
		 {"id":4,"name":"dh","enable":true,"fields":[{"name":"baseUrl","value":"http://darkharrbor:8381/torznab"}],"capabilities":{"categories":[{"id":3000}]}}
		]`)
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/indexer/2":
		_, _ = io.WriteString(w, `{"id":2,"name":"music","priority":7,"fields":[{"name":"baseUrl","value":"x"}],"tags":[3]}`)
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/indexer/3":
		_, _ = io.WriteString(w, `{"id":3,"name":"books","priority":25}`)
	case r.Method == http.MethodPut:
		var body map[string]interface{}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.puts[r.URL.Path] = body
		f.putQuery[r.URL.Path] = r.URL.RawQuery
	default:
		http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusTeapot)
	}
}

func TestEnsureProwlarrMediaTagCreatesAndSeeds(t *testing.T) {
	f := &fakeTagProwlarr{tags: `[{"id":3,"label":"other"}]`, puts: map[string]map[string]interface{}{}, putQuery: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	defer srv.Close()

	res, err := EnsureProwlarrMediaTag(context.Background(), srv.URL, "k", "http://darkharrbor:8381", "")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Created || res.TagID != 12 || !reflect.DeepEqual(res.Tagged, []string{"music", "books"}) {
		t.Fatalf("result = %+v", res)
	}
	if len(f.posts) != 1 || f.posts[0] != `{"label":"darkharrbor-media"}` {
		t.Fatalf("tag posts = %v", f.posts)
	}
	if len(f.puts) != 2 {
		t.Fatalf("puts = %v (tv-only and DH's own indexer must not be tagged)", f.puts)
	}
	music := f.puts["/api/v1/indexer/2"]
	if !reflect.DeepEqual(music["tags"], []interface{}{float64(3), float64(12)}) || music["priority"] != float64(7) || music["fields"] == nil {
		t.Fatalf("music indexer PUT lost settings or tags: %v", music)
	}
	if books := f.puts["/api/v1/indexer/3"]; !reflect.DeepEqual(books["tags"], []interface{}{float64(12)}) || books["priority"] != float64(25) {
		t.Fatalf("books indexer PUT = %v", books)
	}
	if q := f.putQuery["/api/v1/indexer/2"]; q != "forceSave=true" {
		t.Fatalf("PUT query = %q, want forceSave=true", q)
	}
}

func TestEnsureProwlarrMediaTagLeavesTagInUse(t *testing.T) {
	// Tag 3 is already on the "music" indexer: the owner's tag, left alone
	// even though "books" would qualify.
	f := &fakeTagProwlarr{tags: `[{"id":3,"label":"Music-Lane"}]`, puts: map[string]map[string]interface{}{}, putQuery: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	defer srv.Close()

	res, err := EnsureProwlarrMediaTag(context.Background(), srv.URL, "k", "", "music-lane")
	if err != nil {
		t.Fatal(err)
	}
	if res.Created || res.TagID != 3 || len(res.Tagged) != 0 || len(f.posts) != 0 || len(f.puts) != 0 {
		t.Fatalf("existing tag changed: res=%+v posts=%v puts=%v", res, f.posts, f.puts)
	}
}

func TestEnsureProwlarrMediaTagSeedsEmptyExistingTag(t *testing.T) {
	// Tag 5 exists on no indexer (e.g. an earlier run failed after creating
	// it): a re-run seeds it without creating a second tag.
	f := &fakeTagProwlarr{tags: `[{"id":5,"label":"darkharrbor-media"}]`, puts: map[string]map[string]interface{}{}, putQuery: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	defer srv.Close()

	res, err := EnsureProwlarrMediaTag(context.Background(), srv.URL, "k", "http://darkharrbor:8381", "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Created || res.TagID != 5 || !reflect.DeepEqual(res.Tagged, []string{"music", "books"}) || len(f.posts) != 0 {
		t.Fatalf("res=%+v posts=%v", res, f.posts)
	}
	if !reflect.DeepEqual(f.puts["/api/v1/indexer/3"]["tags"], []interface{}{float64(5)}) {
		t.Fatalf("puts = %v", f.puts)
	}
}
