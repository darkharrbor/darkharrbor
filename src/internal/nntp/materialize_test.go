package nntp

import (
	"bytes"
	"testing"
)

func TestMusicRawNZBExactIndexAndTotal(t *testing.T) {
	server := startFakeArticleServer(t, map[string]string{"music@x": "222 article follows"})
	pool := newTestPool(t, server, 1)
	p := &NNTPProvider{pool: pool, log: testLogger()}
	raw := []byte(`<nzb><file subject='"sample.mkv"'><groups><group>test</group></groups><segments><segment bytes="100" number="1">video@x</segment></segments></file><file subject='"track.mp3"'><groups><group>test</group></groups><segments><segment bytes="10" number="1">music@x</segment></segments></file></nzb>`)
	var out bytes.Buffer
	if err := p.StreamRawFile(t.Context(), "music-abc", raw, 1, &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "ABC" {
		t.Fatalf("decoded %q", out.String())
	}
	if server.bodyCount() != 1 {
		t.Fatal("raw retrieval requested video file")
	}
}
func TestMusicRawNZBRejectsIncompleteTotal(t *testing.T) {
	server := startFakeArticleServer(t, map[string]string{"music@x": "222 article follows", "music2@x": "222 article follows"})
	p := &NNTPProvider{pool: newTestPool(t, server, 1), log: testLogger()}
	raw := []byte(`<nzb><file subject='"track.mp3"'><groups><group>test</group></groups><segments><segment bytes="10" number="1">music@x</segment><segment bytes="10" number="2">music2@x</segment></segments></file></nzb>`)
	var out bytes.Buffer
	if err := p.StreamRawFile(t.Context(), "music-abc", raw, 0, &out); err == nil {
		t.Fatal("accepted contradictory yEnc complete file total")
	}
}
