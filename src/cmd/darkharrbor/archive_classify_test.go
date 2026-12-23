package main

import (
	"context"
	"io"
	"log/slog"
	"testing"

	archiveparser "github.com/darkharrbor/darkharrbor/internal/archive"
	"github.com/darkharrbor/darkharrbor/internal/nntp"
)

func TestClassifyNZBContentWithoutConclusiveProviderAbstains(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	got, allowSubjectFallback := classifyNZBContent(context.Background(), log, nil, nil, "fixture", nntp.NZB{})
	if got.Format != archiveparser.FormatUnknown || got.FileIndex != -1 || allowSubjectFallback {
		t.Fatalf("classification = %+v, allow subject fallback = %t", got, allowSubjectFallback)
	}
}

func TestHintNZBArchiveTypePreservesPrecedence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		files []nntp.NZBFile
		want  archiveparser.Format
	}{
		{"rar", []nntp.NZBFile{{Subject: "opaque.RAR"}}, archiveparser.FormatRAR},
		{"zip", []nntp.NZBFile{{Subject: "opaque.zip"}}, archiveparser.FormatZIP},
		{"7z", []nntp.NZBFile{{Subject: "opaque.7z.001"}}, archiveparser.Format7z},
		{"rar wins", []nntp.NZBFile{{Subject: "one.zip"}, {Subject: "two.rar"}}, archiveparser.FormatRAR},
		{"unknown", []nntp.NZBFile{{Subject: "opaque.bin"}}, archiveparser.FormatUnknown},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := hintNZBArchiveType(test.files); got != test.want {
				t.Fatalf("hintNZBArchiveType() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestSelectNZBVideoFilesByEvidencePrecedence(t *testing.T) {
	t.Parallel()
	files := []nntp.NZBFile{
		{Subject: "misleading.mkv"},
		{Subject: "opaque"},
		{Subject: "Recovered.Show.S01E01.mkv"},
	}
	tests := []struct {
		name         string
		exact        map[int]bool
		magic        nntp.MagicClassification
		allowSubject bool
		wantIndex    int
		wantCount    int
		wantExact    bool
	}{
		{
			name:         "par2 exact identity wins",
			exact:        map[int]bool{2: true},
			magic:        nntp.MagicClassification{Format: archiveparser.FormatMKV, FileIndex: 1},
			allowSubject: true,
			wantIndex:    2,
			wantExact:    true,
		},
		{
			name:         "magic wins over subject",
			magic:        nntp.MagicClassification{Format: archiveparser.FormatMKV, FileIndex: 1},
			allowSubject: true,
			wantIndex:    1,
			wantExact:    true,
		},
		{
			name:         "subject is final fallback",
			magic:        nntp.MagicClassification{Format: archiveparser.FormatUnknown, FileIndex: -1},
			allowSubject: true,
			wantIndex:    0,
			wantCount:    2,
		},
		{
			name:      "ambiguous content abstains",
			magic:     nntp.MagicClassification{Format: archiveparser.FormatUnknown, FileIndex: -1, Ambiguous: true},
			wantIndex: -1,
		},
		{
			name:      "cancelled evidence abstains",
			magic:     nntp.MagicClassification{Format: archiveparser.FormatUnknown, FileIndex: -1},
			wantIndex: -1,
		},
		{
			name:         "archive magic refuses video subject",
			magic:        nntp.MagicClassification{Format: archiveparser.FormatRAR, FileIndex: 1},
			allowSubject: true,
			wantIndex:    -1,
		},
		{
			name:      "invalid direct magic index abstains",
			magic:     nntp.MagicClassification{Format: archiveparser.FormatMP4, FileIndex: len(files)},
			wantIndex: -1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, exact := selectNZBVideoFilesByEvidence("", files, test.exact, test.magic, test.allowSubject)
			if test.wantIndex < 0 {
				if len(got) != 0 {
					t.Fatalf("selection = %+v, want abstention", got)
				}
				return
			}
			wantCount := test.wantCount
			if wantCount == 0 {
				wantCount = 1
			}
			if len(got) != wantCount || got[0].NZBFileIdx != test.wantIndex {
				t.Fatalf("selection = %+v, want count %d starting at index %d", got, wantCount, test.wantIndex)
			}
			if exact[got[0].NZBFileIdx] != test.wantExact {
				t.Fatalf("exact[%d] = %t, want %t", got[0].NZBFileIdx, exact[got[0].NZBFileIdx], test.wantExact)
			}
		})
	}
}

func TestNZBDirectSelectionExcludesSameEpisodeSamples(t *testing.T) {
	files := []nntp.NZBFile{
		{Subject: `"Show.S04E01.mkv"`, TotalBytes: 900},
		{Subject: `"Show.S04E01.sample.mkv"`, TotalBytes: 10},
		{Subject: `"9f8e7d6c"`, TotalBytes: 9},
	}
	for _, title := range []string{"", "Show.S04E01"} {
		for _, exact := range []map[int]bool{nil, {0: true}} {
			for _, observed := range [][]int{nil, {0, 1, 2}} {
				got, indexes := selectNZBVideoFilesByEvidence(title, files, exact, nntp.MagicClassification{
					Format: archiveparser.FormatMKV, FileIndex: 0, VideoFileIndexes: observed,
				}, false)
				if len(got) != 1 || got[0].NZBFileIdx != 0 || len(indexes) != 1 {
					t.Fatalf("title=%q exact=%v magic=%v: got %v indexes %v, want original file only", title, exact, observed, got, indexes)
				}
			}
		}
	}
}

func TestNZBDirectSelectionUsesEpisodeFromQuotedName(t *testing.T) {
	files := []nntp.NZBFile{
		{Subject: `[1/2] Show.S04E01 - "Show.S04E01.mkv" yEnc`},
		{Subject: `[2/2] Show.S04E02 - "Show.S04E02.mkv" yEnc`},
		{Subject: `"Show.S04E02.sample.mkv" yEnc`},
	}
	for _, exact := range []map[int]bool{nil, {0: true}} {
		got, indexes := selectNZBVideoFilesByEvidence("", files, exact, nntp.MagicClassification{
			Format: archiveparser.FormatMKV, FileIndex: 0, VideoFileIndexes: []int{0, 1, 2},
		}, false)
		if len(got) != 2 || got[0].NZBFileIdx != 0 || got[1].NZBFileIdx != 1 || len(indexes) != 2 {
			t.Fatalf("exact=%v: got %v indexes %v, want both episodes", exact, got, indexes)
		}
	}
}

func TestNZBDirectSelectionKeepsOpaqueSeasonPack(t *testing.T) {
	files := make([]nntp.NZBFile, 24)
	indexes := make([]int, len(files))
	for i := range files {
		files[i].Subject = `"opaque"`
		indexes[i] = i
	}
	got, exact := selectNZBVideoFilesByEvidence("Show.S04", files, nil, nntp.MagicClassification{
		Format: archiveparser.FormatMKV, FileIndex: 0, VideoFileIndexes: indexes,
	}, false)
	if len(got) != 24 || len(exact) != 24 {
		t.Fatalf("selected %d exact %d, want 24", len(got), len(exact))
	}
}
