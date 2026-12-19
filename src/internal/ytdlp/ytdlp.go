// Package ytdlp provides the unsigned YouTube fallback for the music lane.
package ytdlp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
	"unicode"
)

var (
	ErrPaused      = errors.New("YouTube source paused after rate limit")
	ErrRateLimited = errors.New("YouTube source rate limited")
	videoID        = regexp.MustCompile(`^[A-Za-z0-9_-]{11}$`)
	rateLimit      = regexp.MustCompile(`(?i)(HTTP Error 429|HTTP 429|status code:? 429|429 Too Many Requests)`)
)

const spacing = 36 * time.Second // at most 100 video attempts per hour

// Client serializes unsigned calls. Reuse one client for all music requests.
// The gate protects both the pacing reservation and the 429 pause.
type Client struct {
	gate              chan struct{}
	next, pausedUntil time.Time
	now               func() time.Time
	wait              func(context.Context, time.Duration) error
	run               func(context.Context, string, []string) ([]byte, bool, error)
	tag               func(context.Context, string, string, Tags) error
}

// Tags is the catalog identity written over the video's embedded metadata.
// YouTube titles and channels rarely equal the catalog artist and title.
type Tags struct {
	Artist, Album, Title string
}

func (t Tags) valid() bool {
	ok := func(v string, required bool) bool {
		if strings.TrimSpace(v) == "" {
			return !required && v == ""
		}
		return len(v) <= 512 && !strings.ContainsFunc(v, unicode.IsControl)
	}
	return ok(t.Artist, true) && ok(t.Title, true) && ok(t.Album, false)
}

func New() *Client {
	return &Client{gate: make(chan struct{}, 1), now: time.Now, wait: wait, run: run, tag: tag}
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) execute(ctx context.Context, dir string, cost int, args ...string) ([]byte, error) {
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-c.gate }()
	if c.now().Before(c.pausedUntil) {
		return nil, ErrPaused
	}
	if err := c.wait(ctx, c.next.Sub(c.now())); err != nil {
		return nil, err
	}
	c.next = c.now().Add(time.Duration(cost) * spacing)
	// Ignore local config, plugins, cookies and credentials even when the
	// operator has configured their personal yt-dlp invocation separately.
	base := []string{"--ignore-config", "--no-plugin-dirs", "--no-cookies", "--no-cookies-from-browser", "--no-cache-dir", "--no-js-runtimes", "--js-runtimes", "node", "--sleep-requests", "1", "--retries", "0", "--extractor-retries", "0", "--fragment-retries", "0", "--abort-on-error", "--no-progress"}
	out, limited, err := c.run(ctx, dir, append(base, args...))
	if limited || (err != nil && rateLimit.MatchString(err.Error())) {
		c.pausedUntil = c.now().Add(time.Hour)
		return nil, ErrRateLimited
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Candidate is a flat YouTube search hit. The music app must match duration
// and identity before requesting the download.
type Candidate struct {
	ID       string  `json:"id"`
	Title    string  `json:"title"`
	Channel  string  `json:"channel"`
	Duration float64 `json:"duration"`
}

// Search returns up to three flat search hits. It reserves three video slots
// conservatively, even if fewer results are returned.
func (c *Client) Search(ctx context.Context, query string) ([]Candidate, error) {
	query = strings.TrimSpace(query)
	if query == "" || len(query) > 512 {
		return nil, errors.New("invalid YouTube search query")
	}
	out, err := c.execute(ctx, "", 3, "--flat-playlist", "--skip-download", "--dump-json", "--", "ytsearch3:"+query)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(out))
	var result []Candidate
	for {
		var hit Candidate
		if err := decoder.Decode(&hit); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, errors.New("invalid YouTube search response")
		}
		if videoID.MatchString(hit.ID) && hit.Duration > 0 && strings.TrimSpace(hit.Title) != "" {
			result = append(result, hit)
		}
		if len(result) == 3 {
			break
		}
	}
	return result, nil
}

// Download extracts a single validated YouTube video as audio into an
// existing private staging directory and tags it with the catalog identity.
// The caller verifies its identity and publishes real bytes using the
// materialization path.
func (c *Client) Download(ctx context.Context, source, stagingDir string, tags Tags) error {
	id, err := youtubeID(source)
	if err != nil {
		return err
	}
	if !tags.valid() {
		return errors.New("invalid YouTube catalog tags")
	}
	if !filepath.IsAbs(stagingDir) {
		return errors.New("YouTube staging path must be absolute")
	}
	info, err := os.Lstat(stagingDir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("YouTube staging path must be a private directory")
	}
	entries, err := os.ReadDir(stagingDir)
	if err != nil || len(entries) != 0 {
		return errors.New("YouTube staging directory must be empty")
	}
	_, err = c.execute(ctx, stagingDir, 1, "--no-playlist", "--match-filters", "!is_live", "--extract-audio", "--audio-format", "mp3", "--audio-quality", "0", "--embed-metadata", "--output", "%(id)s.%(ext)s", "--", "https://www.youtube.com/watch?v="+id)
	if err != nil {
		return err
	}
	audio := filepath.Join(stagingDir, id+".mp3")
	file, err := os.Lstat(audio)
	if err != nil || !file.Mode().IsRegular() || file.Size() == 0 {
		return errors.New("YouTube download did not produce audio")
	}
	tagged := audio + ".tagging"
	if err = c.tag(ctx, audio, tagged, tags); err != nil {
		_ = os.Remove(tagged)
		return err
	}
	if err = os.Rename(tagged, audio); err != nil {
		_ = os.Remove(tagged)
		return err
	}
	return nil
}

// tag rewrites the artist, album and title tags without re-encoding.
func tag(ctx context.Context, src, dst string, tags Tags) error {
	args := []string{"-nostdin", "-v", "error", "-protocol_whitelist", "file", "-i", src, "-map", "0", "-c", "copy",
		"-metadata", "artist=" + tags.Artist, "-metadata", "title=" + tags.Title}
	if tags.Album != "" {
		args = append(args, "-metadata", "album="+tags.Album)
	}
	args = append(args, "-id3v2_version", "3", "-f", "mp3", dst)
	if err := exec.CommandContext(ctx, "ffmpeg", args...).Run(); err != nil {
		return fmt.Errorf("tag YouTube audio: %w", err)
	}
	return nil
}

func youtubeID(source string) (string, error) {
	if videoID.MatchString(source) {
		return source, nil
	}
	u, err := url.Parse(source)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" {
		return "", errors.New("invalid YouTube video URL")
	}
	var id string
	switch strings.ToLower(u.Hostname()) {
	case "youtube.com", "www.youtube.com", "music.youtube.com", "m.youtube.com":
		if u.Path == "/watch" {
			id = u.Query().Get("v")
		}
	case "youtu.be":
		id = strings.TrimPrefix(u.Path, "/")
	}
	if !videoID.MatchString(id) {
		return "", errors.New("invalid YouTube video URL")
	}
	return id, nil
}

// boundedOutput prevents unbounded subprocess output. The sliding suffix also
// detects rate-limit diagnostics split across separate writes.
type boundedOutput struct {
	buf     bytes.Buffer
	tail    string
	limited bool
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	chunk := b.tail + string(p)
	b.limited = b.limited || rateLimit.MatchString(chunk)
	if len(chunk) > 128 {
		chunk = chunk[len(chunk)-128:]
	}
	b.tail = chunk
	if remaining := 1<<20 - b.buf.Len(); remaining > 0 {
		b.buf.Write(p[:min(remaining, len(p))])
	}
	return len(p), nil
}

func run(ctx context.Context, dir string, args []string) ([]byte, bool, error) {
	cmd := exec.CommandContext(ctx, "yt-dlp", args...)
	cmd.Dir = dir
	// A canceled download must stop ffmpeg and its other descendants too.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = 5 * time.Second
	var stdout, stderr boundedOutput
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		err = ctx.Err()
	} else if err != nil {
		err = fmt.Errorf("yt-dlp command failed: %w", err)
	}
	// Search stdout contains JSON metadata, including arbitrary video titles.
	// Only non-JSON stdout diagnostics (or a failed command) indicate a 429.
	limited := stderr.limited || (stdout.limited && (err != nil || !jsonLines(stdout.buf.Bytes())))
	return stdout.buf.Bytes(), limited, err
}

func jsonLines(output []byte) bool {
	output = bytes.TrimSpace(output)
	if len(output) == 0 {
		return false
	}
	for _, line := range bytes.Split(output, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] != '{' || !json.Valid(line) {
			return false
		}
	}
	return true
}
