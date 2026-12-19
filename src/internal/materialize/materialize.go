// Package materialize publishes verified music and book releases as real files.
package materialize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

type Track struct {
	Name        string  `json:"name"`
	Artist      string  `json:"artist"`
	Album       string  `json:"album"`
	Title       string  `json:"title"`
	Duration    float64 `json:"duration_seconds"`
	Fingerprint string  `json:"acoustid_fingerprint,omitempty"`
}

type Request struct {
	ID     string  `json:"id"`
	Kind   string  `json:"kind"`
	Tracks []Track `json:"tracks,omitempty"`
}

type Facts struct {
	Artist, Album, Title, Fingerprint string
	Duration                          float64
}

type Probe func(context.Context, string, bool) (Facts, error)
type Fetch func(context.Context, string) error

var validID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`)

func fileKind(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mp3", ".flac", ".m4a", ".m4b", ".ogg", ".opus", ".wav", ".aac":
		return "audio"
	case ".png", ".jpg", ".jpeg":
		return "cover"
	case ".epub", ".pdf":
		return "book"
	}
	return ""
}

func Allowed(kind, name string) bool {
	typ := fileKind(name)
	if kind == "ebook" {
		return typ == "book" || typ == "cover"
	}
	return typ == "audio" || typ == "cover"
}

// Publish stages the acquisition under the configured library root and only
// publishes a complete verified directory. The fetcher owns the empty staging
// directory for the duration of its call.
func Publish(ctx context.Context, root string, req Request, fetch Fetch, probe Probe) (string, error) {
	if !validID.MatchString(req.ID) {
		return "", errors.New("invalid release ID")
	}
	if req.Kind != "album" && req.Kind != "audiobook" && req.Kind != "ebook" {
		return "", errors.New("invalid media kind")
	}
	expected := append([]Track(nil), req.Tracks...)
	names := make(map[string]bool)
	for _, t := range req.Tracks {
		if t.Title == "" || t.Artist == "" || t.Duration <= 0 || math.IsNaN(t.Duration) || math.IsInf(t.Duration, 0) {
			return "", errors.New("incomplete expected track identity")
		}
		if t.Name != "" && names[t.Name] {
			return "", errors.New("duplicate expected track")
		}
		names[t.Name] = true
	}
	if req.Kind != "ebook" && len(expected) == 0 {
		return "", errors.New("expected audio identity required")
	}
	if err := os.MkdirAll(root, 0750); err != nil {
		return "", err
	}
	final := filepath.Join(root, req.ID)
	if _, err := os.Lstat(final); !errors.Is(err, os.ErrNotExist) {
		return "", errors.New("release already exists or inaccessible")
	}
	stage, err := os.MkdirTemp(root, ".incoming-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(stage)
	incoming := filepath.Join(stage, "source")
	ready := filepath.Join(stage, "verified")
	for _, dir := range []string{incoming, ready} {
		if err = os.Mkdir(dir, 0700); err != nil {
			return "", err
		}
	}
	if err = fetch(ctx, incoming); err != nil {
		return "", err
	}
	if err = extractArchives(ctx, incoming, req.Kind); err != nil {
		return "", err
	}
	count := 0
	err = filepath.WalkDir(incoming, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("unsafe source entry %q", d.Name())
		}
		if !Allowed(req.Kind, d.Name()) {
			return nil
		}
		rel, err := filepath.Rel(incoming, path)
		if err != nil {
			return err
		}
		switch fileKind(d.Name()) {
		case "audio":
			fingerprint := false
			for _, track := range expected {
				if (track.Name == "" || track.Name == filepath.ToSlash(rel)) && track.Fingerprint != "" {
					fingerprint = true
				}
			}
			facts, err := probe(ctx, path, fingerprint)
			if err != nil {
				return err
			}
			matched := -1
			// Prefer explicitly named tracks to otherwise matching unnamed tracks.
			for i, track := range expected {
				if track.Name != "" && track.Name != filepath.ToSlash(rel) {
					continue
				}
				if !matchesTrack(facts, track) {
					continue
				}
				if matched == -1 || track.Name != "" {
					matched = i
				}
				if track.Name != "" {
					break
				}
			}
			if matched < 0 {
				return fmt.Errorf("audio identity mismatch for %q", rel)
			}
			expected = append(expected[:matched], expected[matched+1:]...)
			count++
		case "cover":
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			_, _, err = image.DecodeConfig(f)
			_ = f.Close()
			if err != nil {
				return fmt.Errorf("invalid cover %q", rel)
			}
		case "book":
			if err := verifyBook(path); err != nil {
				return err
			}
			count++
		}
		return copyFile(path, filepath.Join(ready, rel))
	})
	if err != nil {
		return "", err
	}
	if count == 0 || len(expected) != 0 {
		return "", errors.New("release is empty or missing tracks")
	}
	if err = ctx.Err(); err != nil {
		return "", err
	}
	// Verified directories always contain files, so concurrent publishers cannot
	// replace a completed release using rename.
	if err = os.Chmod(ready, 0750); err != nil {
		return "", err
	}
	if err = os.Rename(ready, final); err != nil {
		return "", err
	}
	return final, nil
}

func matchesTrack(f Facts, t Track) bool {
	return strings.EqualFold(strings.TrimSpace(f.Artist), strings.TrimSpace(t.Artist)) &&
		strings.EqualFold(strings.TrimSpace(f.Title), strings.TrimSpace(t.Title)) &&
		(t.Album == "" || strings.EqualFold(strings.TrimSpace(f.Album), strings.TrimSpace(t.Album))) &&
		f.Duration > 0 && !math.IsNaN(f.Duration) && !math.IsInf(f.Duration, 0) &&
		math.Abs(f.Duration-t.Duration) <= 2 &&
		(t.Fingerprint == "" || f.Fingerprint == t.Fingerprint)
}

func copyFile(src, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0750); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0640)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if err == nil {
		err = out.Sync()
	}
	closeErr := out.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// ProbeAudio uses local files only, with an audio stream required. fpcalc
// provides the Chromaprint fingerprint used by AcoustID; compare against the
// expected recording fingerprint supplied by the catalog app.
func ProbeAudio(ctx context.Context, path string, fingerprint bool) (Facts, error) {
	result, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-format_whitelist", "mp3,flac,mov,ogg,wav,aac", "-show_entries", "stream=codec_type:stream_disposition=attached_pic:format=duration:format_tags", "-of", "json", path).Output()
	if err != nil {
		return Facts{}, errors.New("audio probe failed")
	}
	var data struct {
		Streams []struct {
			CodecType   string `json:"codec_type"`
			Disposition struct {
				AttachedPic int `json:"attached_pic"`
			} `json:"disposition"`
		} `json:"streams"`
		Format struct {
			Duration string            `json:"duration"`
			Tags     map[string]string `json:"tags"`
		} `json:"format"`
	}
	if json.Unmarshal(result, &data) != nil || len(data.Streams) == 0 {
		return Facts{}, errors.New("audio probe returned no audio")
	}
	audio := 0
	for _, st := range data.Streams {
		if st.CodecType == "audio" {
			audio++
		} else if st.CodecType != "video" || st.Disposition.AttachedPic != 1 {
			return Facts{}, errors.New("unexpected non-audio stream")
		}
	}
	if audio != 1 {
		return Facts{}, errors.New("expected one audio stream")
	}
	duration, err := strconv.ParseFloat(data.Format.Duration, 64)
	if err != nil {
		return Facts{}, errors.New("invalid duration")
	}
	f := Facts{Duration: duration}
	for k, v := range data.Format.Tags {
		switch strings.ToLower(k) {
		case "artist":
			f.Artist = v
		case "album":
			f.Album = v
		case "title":
			f.Title = v
		}
	}
	if fingerprint {
		result, err = exec.CommandContext(ctx, "fpcalc", "-json", path).Output()
		if err != nil {
			return Facts{}, errors.New("AcoustID fingerprint calculation failed")
		}
		var fingerprintData struct {
			Fingerprint string `json:"fingerprint"`
		}
		if json.Unmarshal(result, &fingerprintData) != nil || fingerprintData.Fingerprint == "" {
			return Facts{}, errors.New("invalid fingerprint")
		}
		f.Fingerprint = fingerprintData.Fingerprint
	}
	return f, nil
}
