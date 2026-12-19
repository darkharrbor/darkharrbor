package ytdlp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestUnsignedDownloadArgumentsAndPacing(t *testing.T) {
	client := New()
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	client.now = func() time.Time { return now }
	var waits []time.Duration
	client.wait = func(ctx context.Context, d time.Duration) error {
		if d > 0 {
			waits = append(waits, d)
			now = now.Add(d)
		}
		return ctx.Err()
	}
	var calls, tagged int
	client.tag = func(_ context.Context, src, dst string, tags Tags) error {
		tagged++
		if tags != song || filepath.Base(src) != "abcdefghijk.mp3" {
			t.Fatalf("tag src=%s tags=%+v", src, tags)
		}
		return os.WriteFile(dst, []byte("tagged"), 0600)
	}
	client.run = func(_ context.Context, dir string, args []string) ([]byte, bool, error) {
		calls++
		for _, want := range []string{"--ignore-config", "--no-plugin-dirs", "--no-cookies", "--no-cookies-from-browser", "--js-runtimes", "node", "--sleep-requests", "--no-playlist", "--extract-audio", "--embed-metadata"} {
			if !slices.Contains(args, want) {
				t.Fatalf("missing argument %s: %v", want, args)
			}
		}
		if last := args[len(args)-1]; last != "https://www.youtube.com/watch?v=abcdefghijk" {
			t.Fatalf("source not canonicalized: %s", last)
		}
		return nil, false, os.WriteFile(filepath.Join(dir, "abcdefghijk.mp3"), []byte("audio"), 0600)
	}
	for i := 0; i < 3; i++ {
		if err := client.Download(t.Context(), "https://music.youtube.com/watch?v=abcdefghijk&list=playlist", privateDir(t), song); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 3 || tagged != 3 || !slices.Equal(waits, []time.Duration{spacing, spacing}) {
		t.Fatalf("calls=%d waits=%v", calls, waits)
	}
}

func TestRateLimitPausesAllRequestsForHour(t *testing.T) {
	client := New()
	now := time.Now()
	client.now = func() time.Time { return now }
	client.wait = func(context.Context, time.Duration) error { return nil }
	calls := 0
	client.run = func(context.Context, string, []string) ([]byte, bool, error) {
		calls++
		return nil, calls == 1, nil
	}
	if _, err := client.Search(t.Context(), "song"); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("first request = %v", err)
	}
	now = now.Add(time.Hour - time.Second)
	if err := client.Download(t.Context(), "abcdefghijk", privateDir(t), song); !errors.Is(err, ErrPaused) {
		t.Fatalf("download during pause = %v", err)
	}
	if calls != 1 {
		t.Fatalf("rate limited source called %d times", calls)
	}
	now = now.Add(time.Second)
	if _, err := client.Search(t.Context(), "song"); err != nil || calls != 2 {
		t.Fatalf("after pause calls=%d err=%v", calls, err)
	}
}

func TestSearchResultsAndBudget(t *testing.T) {
	client := New()
	now := time.Now()
	client.now = func() time.Time { return now }
	client.wait = func(context.Context, time.Duration) error { return nil }
	client.run = func(_ context.Context, _ string, args []string) ([]byte, bool, error) {
		if args[len(args)-1] != "ytsearch3:artist --track" {
			t.Fatalf("search escaped argv boundary: %v", args)
		}
		return []byte("{\"id\":\"abcdefghijk\",\"title\":\"song\",\"duration\":180,\"channel\":\"artist\"}\n{\"id\":\"other\",\"title\":\"bad\",\"duration\":99}"), false, nil
	}
	hits, err := client.Search(t.Context(), "artist --track")
	if err != nil || len(hits) != 1 || hits[0].Duration != 180 || !client.next.Equal(now.Add(3*spacing)) {
		t.Fatalf("hits=%+v err=%v next=%v", hits, err, client.next)
	}
}

func TestRejectNonVideoAndEmptyDownload(t *testing.T) {
	client := New()
	calls := 0
	client.run = func(context.Context, string, []string) ([]byte, bool, error) { calls++; return nil, false, nil }
	for _, source := range []string{"https://127.0.0.1/watch?v=abcdefghijk", "https://youtube.com.evil.test/watch?v=abcdefghijk", "https://youtube.com/playlist?list=abcdefghijk", "https://user@youtube.com/watch?v=abcdefghijk", "--exec=evil"} {
		if err := client.Download(t.Context(), source, privateDir(t), song); err == nil {
			t.Fatalf("accepted %s", source)
		}
	}
	if calls != 0 {
		t.Fatalf("invalid sources made %d calls", calls)
	}
	if err := client.Download(t.Context(), "abcdefghijk", privateDir(t), song); err == nil {
		t.Fatal("empty download accepted")
	}
}

func TestRateLimitDetectedAcrossWrites(t *testing.T) {
	var output boundedOutput
	_, _ = output.Write([]byte("WARNING: HTTP Error 4"))
	_, _ = output.Write([]byte("29: Too Many Requests"))
	if !output.limited {
		t.Fatal("split 429 missed")
	}
}

func privateDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestRunFindsRateLimitRegardlessOfExitStatusOrStream(t *testing.T) {
	bin := privateDir(t)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, script := range []string{
		"echo 'HTTP Error 429' >&2\nexit 1",
		"echo 'HTTP Error 429'\nexit 1",
		"echo 'WARNING: HTTP Error 429' >&2\nexit 0",
		"echo 'WARNING: HTTP Error 429'\nexit 0",
	} {
		if err := os.WriteFile(filepath.Join(bin, "yt-dlp"), []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
		_, limited, err := run(t.Context(), bin, nil)
		if !limited {
			t.Fatalf("missed 429: script=%s err=%v", script, err)
		}
	}
}

func TestSearchTitleDoesNotTripRateLimit(t *testing.T) {
	bin := privateDir(t)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	script := "#!/bin/sh\necho '{\"id\":\"abcdefghijk\",\"title\":\"How to fix HTTP Error 429\"}'\n"
	if err := os.WriteFile(filepath.Join(bin, "yt-dlp"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	_, limited, err := run(t.Context(), bin, nil)
	if limited || err != nil {
		t.Fatalf("title tripped circuit: limited=%v err=%v", limited, err)
	}
}

var song = Tags{Artist: "Artist", Album: "Album", Title: "Song"}

func TestDownloadRejectsInvalidTags(t *testing.T) {
	client := New()
	calls := 0
	client.run = func(context.Context, string, []string) ([]byte, bool, error) { calls++; return nil, false, nil }
	for _, tags := range []Tags{{Title: "Song"}, {Artist: "Artist"}, {Artist: " ", Title: "Song"}, {Artist: "Artist", Title: "Song\nartist=x"}, {Artist: "Artist", Title: "Song", Album: " "}, {Artist: strings.Repeat("a", 513), Title: "Song"}} {
		if err := client.Download(t.Context(), "abcdefghijk", privateDir(t), tags); err == nil {
			t.Fatalf("accepted tags %+v", tags)
		}
	}
	if calls != 0 {
		t.Fatalf("invalid tags made %d calls", calls)
	}
}

func TestDownloadTagFailureLeavesNoTempFile(t *testing.T) {
	client := New()
	client.wait = func(context.Context, time.Duration) error { return nil }
	client.run = func(_ context.Context, dir string, _ []string) ([]byte, bool, error) {
		return nil, false, os.WriteFile(filepath.Join(dir, "abcdefghijk.mp3"), []byte("audio"), 0600)
	}
	client.tag = func(_ context.Context, _, dst string, _ Tags) error {
		_ = os.WriteFile(dst, []byte("partial"), 0600)
		return errors.New("ffmpeg failed")
	}
	dir := privateDir(t)
	if err := client.Download(t.Context(), "abcdefghijk", dir, song); err == nil {
		t.Fatal("tag failure accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, "abcdefghijk.mp3.tagging")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temp file left: %v", err)
	}
}

// TestTagWritesCatalogIdentity runs the real ffmpeg tagger over yt-dlp style
// metadata and checks the tags ffprobe reads back, as ProbeAudio does.
func TestTagWritesCatalogIdentity(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	if _, err := exec.LookPath("ffprobe"); err != nil {
		t.Skip("ffprobe not installed")
	}
	dir := privateDir(t)
	src := filepath.Join(dir, "abcdefghijk.mp3")
	if out, err := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "sine=duration=1", "-metadata", "artist=Some Channel", "-metadata", "title=Artist - Song (Official Video)", "-f", "mp3", src).CombinedOutput(); err != nil {
		t.Skipf("ffmpeg cannot encode mp3: %v %s", err, out)
	}
	if err := tag(t.Context(), src, src+".tagging", Tags{Artist: "Ärtist: -x", Album: "Album", Title: "Song = 1"}); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("ffprobe", "-v", "error", "-show_entries", "format_tags", "-of", "json", src+".tagging").Output()
	if err != nil {
		t.Fatal(err)
	}
	var probe struct {
		Format struct {
			Tags map[string]string `json:"tags"`
		} `json:"format"`
	}
	if err := json.Unmarshal(out, &probe); err != nil {
		t.Fatal(err)
	}
	if got := probe.Format.Tags; got["artist"] != "Ärtist: -x" || got["title"] != "Song = 1" || got["album"] != "Album" {
		t.Fatalf("tags = %v", got)
	}
}
