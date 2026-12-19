package materialize

import (
	"archive/zip"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestMaterializeFiltersAndVerifies(t *testing.T) {
	root := t.TempDir()
	expected := Track{Name: "song.mp3", Artist: "Artist", Title: "Song", Album: "Album", Duration: 10, Fingerprint: "known"}
	req := Request{ID: "album", Kind: "album", Tracks: []Track{expected}}
	fetch := func(_ context.Context, dir string) error {
		if err := os.WriteFile(filepath.Join(dir, "song.mp3"), []byte("audio"), 0600); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, "ignore.exe"), []byte("junk"), 0600)
	}
	probe := func(_ context.Context, _ string, fingerprint bool) (Facts, error) {
		if !fingerprint {
			t.Error("expected fingerprint check")
		}
		return Facts{Artist: "Artist", Title: "Song", Album: "Album", Duration: 10, Fingerprint: "known"}, nil
	}
	path, err := Publish(t.Context(), root, req, fetch, probe)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(path, "song.mp3"))
	if err != nil || string(b) != "audio" {
		t.Fatalf("output %q: %v", b, err)
	}
	if _, err = os.Stat(filepath.Join(path, "ignore.exe")); !os.IsNotExist(err) {
		t.Fatal("extraneous payload published")
	}
	if _, err = Publish(t.Context(), root, req, fetch, probe); err == nil {
		t.Fatal("overwrote existing release")
	}
}

func TestMaterializeRejectsIdentityMismatch(t *testing.T) {
	for _, bad := range []Facts{
		{Artist: "Wrong", Title: "Song", Album: "Album", Duration: 10, Fingerprint: "known"},
		{Artist: "Artist", Title: "Song", Album: "Album", Duration: 100, Fingerprint: "known"},
		{Artist: "Artist", Title: "Song", Album: "Album", Duration: 10, Fingerprint: "wrong"},
	} {
		root := t.TempDir()
		req := Request{ID: "album", Kind: "album", Tracks: []Track{{Name: "song.mp3", Artist: "Artist", Title: "Song", Album: "Album", Duration: 10, Fingerprint: "known"}}}
		_, err := Publish(t.Context(), root, req, func(_ context.Context, dir string) error {
			return os.WriteFile(filepath.Join(dir, "song.mp3"), []byte("audio"), 0600)
		}, func(_ context.Context, _ string, _ bool) (Facts, error) { return bad, nil })
		if err == nil {
			t.Fatal("accepted wrong identity")
		}
		entries, err := os.ReadDir(root)
		if err != nil || len(entries) != 0 {
			t.Fatalf("partial release or stage leaked: %v %v", entries, err)
		}
	}
}

func TestMaterializeEBook(t *testing.T) {
	root := t.TempDir()
	req := Request{ID: "book", Kind: "ebook"}
	path, err := Publish(t.Context(), root, req, func(_ context.Context, dir string) error {
		return os.WriteFile(filepath.Join(dir, "book.pdf"), []byte("%PDF-1.5\n"), 0600)
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(path, "book.pdf")); err != nil {
		t.Fatal(err)
	}
}

func TestMaterializeRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	req := Request{ID: "book", Kind: "ebook"}
	_, err := Publish(t.Context(), root, req, func(_ context.Context, dir string) error {
		return os.Symlink("/etc/passwd", filepath.Join(dir, "book.pdf"))
	}, nil)
	if err == nil {
		t.Fatal("accepted symlink")
	}
}

func TestMaterializeRealAudioProbe(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg unavailable")
	}
	if _, err := exec.LookPath("ffprobe"); err != nil {
		t.Skip("ffprobe unavailable")
	}
	root := t.TempDir()
	req := Request{ID: "album", Kind: "album", Tracks: []Track{{Name: "song.mp3", Artist: "Artist", Title: "Song", Album: "Album", Duration: 2}}}
	path, err := Publish(t.Context(), root, req, func(ctx context.Context, dir string) error {
		return exec.CommandContext(ctx, "ffmpeg", "-v", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=2", "-metadata", "artist=Artist", "-metadata", "album=Album", "-metadata", "title=Song", filepath.Join(dir, "song.mp3")).Run()
	}, ProbeAudio)
	if err != nil {
		t.Fatal(err)
	}
	facts, err := ProbeAudio(t.Context(), filepath.Join(path, "song.mp3"), false)
	if err != nil || facts.Artist != "Artist" {
		t.Fatalf("published audio: %+v %v", facts, err)
	}
}

func TestMaterializeZipAndUnnamedTrack(t *testing.T) {
	root := t.TempDir()
	req := Request{ID: "zip", Kind: "album", Tracks: []Track{{Artist: "Artist", Title: "Song", Duration: 10}}}
	path, err := Publish(t.Context(), root, req, func(_ context.Context, dir string) error {
		f, err := os.Create(filepath.Join(dir, "release.zip"))
		if err != nil {
			return err
		}
		z := zip.NewWriter(f)
		for name, payload := range map[string]string{"disc/track.mp3": "music", "readme.exe": "junk"} {
			w, err := z.Create(name)
			if err != nil {
				return err
			}
			if _, err = w.Write([]byte(payload)); err != nil {
				return err
			}
		}
		if err = z.Close(); err != nil {
			return err
		}
		return f.Close()
	}, func(_ context.Context, _ string, _ bool) (Facts, error) {
		return Facts{Artist: "Artist", Title: "Song", Duration: 10}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(path, "disc/track.mp3"))
	if err != nil || string(b) != "music" {
		t.Fatalf("zip extraction: %q %v", b, err)
	}
}
func TestMaterializeZipRejectsTraversal(t *testing.T) {
	root := t.TempDir()
	req := Request{ID: "zip", Kind: "ebook"}
	_, err := Publish(t.Context(), root, req, func(_ context.Context, dir string) error {
		f, err := os.Create(filepath.Join(dir, "release.zip"))
		if err != nil {
			return err
		}
		z := zip.NewWriter(f)
		w, err := z.Create("../escape.pdf")
		if err != nil {
			return err
		}
		if _, err = w.Write([]byte("%PDF-")); err != nil {
			return err
		}
		if err = z.Close(); err != nil {
			return err
		}
		return f.Close()
	}, nil)
	if err == nil {
		t.Fatal("accepted traversing archive path")
	}
}
