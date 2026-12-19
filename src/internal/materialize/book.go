package materialize

import (
	"archive/zip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

func verifyBook(path string) error {
	if strings.EqualFold(filepath.Ext(path), ".pdf") {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		b := make([]byte, 5)
		if _, err := io.ReadFull(f, b); err != nil || string(b) != "%PDF-" {
			return errors.New("invalid PDF")
		}
		return nil
	}
	r, err := zip.OpenReader(path)
	if err != nil {
		return err
	}
	defer r.Close()
	for _, f := range r.File {
		if f.Name != "mimetype" {
			continue
		}
		if f.UncompressedSize64 != 20 {
			return errors.New("invalid EPUB mimetype")
		}
		data, err := f.Open()
		if err != nil {
			return err
		}
		typ, err := io.ReadAll(io.LimitReader(data, 21))
		_ = data.Close()
		if err != nil || string(typ) != "application/epub+zip" {
			return errors.New("invalid EPUB mimetype")
		}
		return nil
	}
	return errors.New("missing EPUB mimetype")
}
