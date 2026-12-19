package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/materialize"
	"github.com/darkharrbor/darkharrbor/internal/nntp"
	"github.com/darkharrbor/darkharrbor/internal/provider"
	"github.com/darkharrbor/darkharrbor/internal/store"
	"github.com/darkharrbor/darkharrbor/internal/ytdlp"
)

var musicYouTube = ytdlp.New()

type musicMaterializeRequest struct {
	materialize.Request
	NZBToken   string `json:"nzb_token,omitempty"`
	InfoHash   string `json:"info_hash,omitempty"`
	YouTubeURL string `json:"youtube_url,omitempty"`
}

func (s *Server) handleMusicMaterialize(w http.ResponseWriter, r *http.Request) {
	var req musicMaterializeRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "invalid materialization request", 400)
		return
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		http.Error(w, "invalid materialization request", 400)
		return
	}
	sources := 0
	for _, v := range []string{req.NZBToken, req.InfoHash, req.YouTubeURL} {
		if v != "" {
			sources++
		}
	}
	if sources != 1 || (req.YouTubeURL != "" && req.Kind == "ebook") {
		http.Error(w, "exactly one compatible source required", 400)
		return
	}
	// A YouTube URL yields one video, so it can satisfy only one track.
	if req.YouTubeURL != "" && len(req.Tracks) != 1 {
		http.Error(w, "YouTube source requires exactly one expected track", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	fetch := func(ctx context.Context, dir string) error {
		switch {
		case req.NZBToken != "":
			link, ok := s.nzbProxyGet(req.NZBToken)
			if !ok {
				return errors.New("unknown NZB token")
			}
			data, err := s.fetchNZBBytes(ctx, link)
			if err != nil {
				return err
			}
			if err = validateFetchedNZB(data); err != nil {
				return err
			}
			return s.fetchMusicNZB(ctx, req, dir, data)
		case req.InfoHash != "":
			return s.fetchMusicTorrent(ctx, req, dir)
		default:
			// The music app verified this video's identity before requesting it;
			// tag it with the catalog identity so Publish can match it. Duration
			// and any fingerprint are still checked against the real audio.
			t := req.Tracks[0]
			return musicYouTube.Download(ctx, req.YouTubeURL, dir, ytdlp.Tags{Artist: t.Artist, Album: t.Album, Title: t.Title})
		}
	}
	path, err := materialize.Publish(ctx, filepath.Join(s.cfg.Data.Root, "music"), req.Request, fetch, materialize.ProbeAudio)
	if errors.Is(err, ytdlp.ErrRateLimited) || errors.Is(err, ytdlp.ErrPaused) {
		w.Header().Set("Retry-After", "3600")
		http.Error(w, "YouTube source paused", http.StatusTooManyRequests)
		return
	}
	if err != nil {
		// Provider URLs and credentials may be embedded in upstream errors.
		s.log.Warn("music materialization failed", "release_id", req.ID)
		http.Error(w, "music materialization failed", http.StatusConflict)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"path": path})
}

var quotedNZBName = regexp.MustCompile(`"([^"]+)"`)

// musicNZBName returns the file name in an NZB subject when it is a file the
// release kind may keep. Quoted names win; otherwise an unquoted
// whitespace-separated token such as `track.flac yEnc (1/9)` is used.
func musicNZBName(kind, subject string) (string, bool) {
	var names []string
	for _, match := range quotedNZBName.FindAllStringSubmatch(subject, -1) {
		names = append(names, match[1])
	}
	if len(names) == 0 {
		for _, field := range strings.Fields(subject) {
			names = append(names, strings.Trim(field, "[]()<>"))
		}
	}
	for _, name := range names {
		if (materialize.Allowed(kind, name) || materialize.ArchivePart(name)) && safeMusicFilename(name) {
			return name, true
		}
	}
	return "", false
}

func (s *Server) fetchMusicNZB(ctx context.Context, req musicMaterializeRequest, dir string, data []byte) error {
	nzb, err := nntp.ParseNZB(data)
	if err != nil {
		return err
	}
	type nzbFile struct {
		index int
		name  string
	}
	var files []nzbFile
	seen := map[string]bool{}
	for i, f := range nzb.Files {
		if name, ok := musicNZBName(req.Kind, f.Subject); ok && !seen[name] {
			seen[name] = true
			files = append(files, nzbFile{i, name})
		}
	}
	if len(files) == 0 {
		return errors.New("NZB has no named files for this release kind")
	}
	_, prov, ok := s.pickUsenetProvider(nil)
	if !ok {
		return errors.New("usenet unavailable")
	}
	raw, ok := prov.(interface {
		StreamRawFile(context.Context, string, []byte, int, io.Writer) error
	})
	if !ok {
		return errors.New("raw usenet retrieval unavailable")
	}
	for _, f := range files {
		out, err := os.OpenFile(filepath.Join(dir, f.name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		err = raw.StreamRawFile(ctx, "music-"+req.ID, data, f.index, out)
		closeErr := out.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func safeMusicFilename(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name && !strings.ContainsAny(name, "\\\x00\r\n")
}

func (s *Server) fetchMusicTorrent(ctx context.Context, req musicMaterializeRequest, dir string) error {
	hash := normalizeBTIH(req.InfoHash)
	if hash == "" {
		return errors.New("invalid torrent hash")
	}
	magnet, ok := s.magnetCacheGet(ctx, hash)
	if !ok || extractInfoHash(magnet) != hash {
		return errors.New("unknown torrent hash")
	}
	item := &store.Item{ID: "music-" + req.ID, SourceType: store.SourceTypeTorrent, SourceURI: &magnet, InfoHash: &hash}
	var laneErr error
	for _, lane := range s.lanes {
		item.RemoteID = nil
		if lane.Prov == nil || !lane.Prov.Capabilities().CacheOracle {
			continue
		}
		cached, err := lane.Prov.CheckCached(ctx, item)
		if err != nil || cached == nil || !cached.Cached {
			continue
		}
		res, err := lane.Prov.Submit(ctx, item, provider.SubmitOptions{AddOnlyIfCached: true})
		if err != nil || res == nil || res.RemoteID == "" {
			continue
		}
		item.RemoteID = &res.RemoteID
		// Cache-oracle file IDs need not be the IDs of the created task.
		// Download only from the provider's authoritative task file list.
		// A lane whose task is not ready yet has written nothing, so the
		// next cache lane may still serve the release.
		status, err := lane.Prov.Poll(ctx, item)
		if err != nil {
			laneErr = err
			continue
		}
		if status == nil || !status.DownloadReady {
			laneErr = errors.New("cached torrent not ready")
			continue
		}
		for _, file := range status.Files {
			name := file.RelativePath
			if name == "" {
				name = file.Name
			}
			if !filepath.IsLocal(name) || strings.ContainsAny(name, "\\\x00\r\n") {
				return errors.New("unsafe provider file path")
			}
			if !materialize.Allowed(req.Kind, name) && !materialize.ArchivePart(name) {
				continue
			}
			if file.Size <= 0 || file.Size > 20<<30 {
				return errors.New("invalid file size")
			}
			url, err := lane.Prov.RequestDownloadURL(ctx, item, file.FileID)
			if err != nil {
				return err
			}
			dest := filepath.Join(dir, name)
			if err = os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
				return err
			}
			if err = downloadMusicFile(ctx, url, dest, file.Size); err != nil {
				return err
			}
		}
		return nil
	}
	if laneErr != nil {
		return laneErr
	}
	return errors.New("torrent unavailable in configured cache")
}

func downloadMusicFile(ctx context.Context, source, dest string, size int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
	if err != nil {
		return err
	}
	client := &http.Client{}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("provider download status %d", response.StatusCode)
	}
	file, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	n, err := io.Copy(file, io.LimitReader(response.Body, size+1))
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if n != size {
		return errors.New("incomplete provider download")
	}
	return nil
}
