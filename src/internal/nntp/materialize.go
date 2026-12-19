package nntp

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// StreamRawFile downloads the exact parsed NZB file by its full-list index.
// It bypasses playback's video-filtered file indexes and speculative
// byte-offset cache, verifies every segment and the yEnc logical file total,
// and writes only complete decoded payloads in segment order.
func (p *NNTPProvider) StreamRawFile(ctx context.Context, itemID string, nzbData []byte, fileIndex int, w io.Writer) error {
	nzb, err := ParseNZB(nzbData)
	if err != nil {
		return err
	}
	if fileIndex < 0 || fileIndex >= len(nzb.Files) {
		return errors.New("raw NZB file index out of range")
	}
	segments := nzb.Files[fileIndex].Segments
	if len(segments) == 0 {
		return errors.New("raw NZB file is empty")
	}
	for i, seg := range segments {
		if seg.Number != i+1 {
			return errors.New("raw NZB segments are incomplete")
		}
	}
	ctx = withAccountingItemID(ctx, itemID)
	var total, written int64
	for _, seg := range segments {
		var payload []byte
		var declared int64
		err := fetchArticleWithRetryAtCRCTotal(ctx, p.pool, p.log, "music", seg.Number, seg.MessageID, seg.PostedAt, true, func(data []byte, fileTotal int64) error {
			payload = data
			declared = fileTotal
			return nil
		})
		if err != nil {
			return err
		}
		if declared <= 0 || (total != 0 && total != declared) {
			return errors.New("contradictory yEnc file total")
		}
		total = declared
		if int64(len(payload)) > total-written {
			return errors.New("raw NZB file exceeds yEnc total")
		}
		n, err := w.Write(payload)
		if err != nil {
			return err
		}
		if n != len(payload) {
			return errors.New("short raw NZB write")
		}
		written += int64(n)
	}
	if written != total {
		return fmt.Errorf("raw NZB length mismatch: got %d expected %d", written, total)
	}
	return nil
}
