package materialize

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const maxArchiveBytes int64 = 20 << 30

var oldRARPart = regexp.MustCompile(`(?i)\.r[0-9]{2}$`)
var newRARPart = regexp.MustCompile(`(?i)\.part([0-9]+)\.rar$`)
var split7zPart = regexp.MustCompile(`(?i)\.7z\.([0-9]+)$`)

func ArchivePart(name string) bool {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".zip", ".rar", ".7z":
		return true
	}
	return oldRARPart.MatchString(name) || split7zPart.MatchString(name)
}

func archiveFirstVolume(name string) bool {
	if m := newRARPart.FindStringSubmatch(name); m != nil {
		n, _ := strconv.Atoi(m[1])
		return n == 1
	}
	if m := split7zPart.FindStringSubmatch(name); m != nil {
		n, _ := strconv.Atoi(m[1])
		return n == 1
	}
	return ArchivePart(name) && !oldRARPart.MatchString(name)
}

func extractArchives(ctx context.Context, root, kind string) error {
	var archives []string
	if err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() && archiveFirstVolume(d.Name()) {
			archives = append(archives, path)
		}
		return nil
	}); err != nil {
		return err
	}
	remaining := int64(maxArchiveBytes)
	for _, archive := range archives {
		if err := ctx.Err(); err != nil {
			return err
		}
		if strings.EqualFold(filepath.Ext(archive), ".zip") {
			if err := extractZIP(ctx, archive, root, kind, &remaining); err != nil {
				return err
			}
		} else if err := extract7z(ctx, archive, root, kind, &remaining); err != nil {
			return err
		}
	}
	return nil
}

func memberPath(root, name string) (string, error) {
	if !filepath.IsLocal(name) || strings.ContainsAny(name, "\\\x00\r\n") || strings.HasPrefix(name, "@") {
		return "", errors.New("unsafe archive member path")
	}
	for _, part := range strings.Split(name, "/") {
		if part == ".." || part == "." {
			return "", errors.New("unsafe archive member path")
		}
	}
	return filepath.Join(root, name), nil
}

func extractZIP(ctx context.Context, archive, root, kind string, remaining *int64) error {
	reader, err := zip.OpenReader(archive)
	if err != nil {
		return err
	}
	defer reader.Close()
	for _, entry := range reader.File {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !Allowed(kind, entry.Name) {
			continue
		}
		if !entry.Mode().IsRegular() || entry.UncompressedSize64 > uint64(*remaining) {
			return errors.New("unsafe or oversized ZIP member")
		}
		dest, err := memberPath(root, entry.Name)
		if err != nil {
			return err
		}
		input, err := entry.Open()
		if err != nil {
			return err
		}
		err = writeArchiveMember(dest, int64(entry.UncompressedSize64), remaining, func(w io.Writer) error {
			_, err := io.Copy(w, input)
			return err
		})
		_ = input.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

type archiveMember struct {
	Name string
	Size int64
}

func parse7zListing(data string) ([]archiveMember, error) {
	_, entries, ok := strings.Cut(data, "----------\n")
	if !ok {
		return nil, errors.New("invalid archive listing")
	}
	var out []archiveMember
	for _, entry := range strings.Split(entries, "\n\n") {
		var member archiveMember
		var folder, link bool
		for _, line := range strings.Split(entry, "\n") {
			key, value, ok := strings.Cut(line, " = ")
			if !ok {
				continue
			}
			switch key {
			case "Path":
				member.Name = value
			case "Size":
				n, err := strconv.ParseInt(value, 10, 64)
				if err != nil {
					return nil, err
				}
				member.Size = n
			case "Folder":
				folder = value == "+"
			case "Symbolic Link", "Hard Link":
				link = value != ""
			}
		}
		if member.Name == "" || folder {
			continue
		}
		if link {
			return nil, errors.New("archive link entry")
		}
		out = append(out, member)
	}
	return out, nil
}

func extract7z(ctx context.Context, archive, root, kind string, remaining *int64) error {
	binary, err := exec.LookPath("7z")
	if err != nil {
		binary, err = exec.LookPath("7zz")
		if err != nil {
			return errors.New("7zip unavailable")
		}
	}
	list := exec.CommandContext(ctx, binary, "l", "-slt", "-sccUTF-8", "-p-", "--", archive)
	var listing bytes.Buffer
	list.Stdout = &limitedArchiveWriter{Writer: &listing, left: 4 << 20}
	if err = list.Run(); err != nil {
		return errors.New("archive listing failed")
	}
	members, err := parse7zListing(strings.ReplaceAll(listing.String(), "\r\n", "\n"))
	if err != nil {
		return err
	}
	for _, member := range members {
		if !Allowed(kind, member.Name) {
			continue
		}
		dest, err := memberPath(root, member.Name)
		if err != nil {
			return err
		}
		err = writeArchiveMember(dest, member.Size, remaining, func(w io.Writer) error {
			// The extractor writes only stdout. It never writes an archive-controlled
			// path or follows a link while publishing files.
			cmd := exec.CommandContext(ctx, binary, "x", "-so", "-spd", "-p-", "--", archive, member.Name)
			cmd.Stdout = w
			if err := cmd.Run(); err != nil {
				return errors.New("archive extraction failed")
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

type limitedArchiveWriter struct {
	io.Writer
	left int64
}

func (w *limitedArchiveWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.left {
		return 0, errors.New("archive exceeds expected size")
	}
	n, err := w.Writer.Write(p)
	w.left -= int64(n)
	return n, err
}

func writeArchiveMember(dest string, size int64, remaining *int64, extract func(io.Writer) error) error {
	if size <= 0 || size > *remaining {
		return errors.New("invalid archive member size")
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return err
	}
	file, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	sink := &limitedArchiveWriter{Writer: file, left: size}
	err = extract(sink)
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if sink.left != 0 {
		return fmt.Errorf("archive member shorter than declared")
	}
	*remaining -= size
	return nil
}
