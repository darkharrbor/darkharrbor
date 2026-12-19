package nntp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	archiveparser "github.com/darkharrbor/darkharrbor/internal/archive"
	"github.com/darkharrbor/darkharrbor/internal/contentproof"
	"github.com/darkharrbor/darkharrbor/internal/rangecache"
)

// ErrCrossLaneAbstain identifies every safe rung-5 no-op.
var ErrCrossLaneAbstain = errors.New("nntp: cross-lane recovery abstained")

// CrossLaneBlock is one XR-verified IFSC block. Lane is secret-free and used
// only for aggregate counters; no source identity is persisted.
type CrossLaneBlock struct {
	Data []byte
	Lane contentproof.Lane
}

// CrossLaneRecover feeds one exact IFSC proof through the shared XR owner.
type CrossLaneRecover func(ctx context.Context, itemID string, fileIndex int, fileSize int64, proof PAR2Proof) (CrossLaneBlock, error)

// SetCrossLaneRecovery installs optional rung 5. A nil callback leaves all
// existing streams byte-identical; the one-slot provider bound is cancellable.
func (p *NNTPProvider) SetCrossLaneRecovery(recover CrossLaneRecover) {
	if p == nil {
		return
	}
	p.crossLaneRecover = recover
	if recover == nil {
		p.crossLaneSlot = nil
		return
	}
	p.crossLaneSlot = make(chan struct{}, 1)
}

// RecoverSegment preserves rung order: provider rungs, PAR2 reconstruction,
// then proof-gated cross-lane recovery. One wall-clock budget covers rungs 4
// and 5 together; cancellation never advances to another rung.
func (s *par2RepairSession) RecoverSegment(ctx context.Context, segIndex int) ([]byte, error) {
	if s == nil {
		return nil, ErrPAR2RepairAbstain
	}
	ctx, cancel := context.WithTimeout(ctx, s.budget.MaxDuration)
	defer cancel()
	data, repairErr := s.RepairSegment(ctx, segIndex)
	if repairErr == nil {
		return data, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, crossErr := s.recoverCrossLaneSegment(ctx, segIndex)
	if crossErr == nil {
		return data, nil
	}
	return nil, errors.Join(repairErr, crossErr)
}

func (s *par2RepairSession) recoverCrossLaneSegment(ctx context.Context, segIndex int) ([]byte, error) {
	if s.provider == nil || s.provider.crossLaneRecover == nil || s.provider.crossLaneSlot == nil {
		return nil, ErrCrossLaneAbstain
	}
	select {
	case s.provider.crossLaneSlot <- struct{}{}:
		defer func() { <-s.provider.crossLaneSlot }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	geo, proof, err := s.resolveGeometry(ctx)
	if err != nil {
		return nil, err
	}
	target, ok := geo.FileByNZBIndex(s.targetIdx)
	if !ok || proof.Length() != target.Length {
		return nil, fmt.Errorf("%w: IFSC domain does not describe the streamed file", ErrCrossLaneAbstain)
	}
	result, err := recoverCrossLaneSpan(
		ctx,
		&par2NZBRepairReader{session: s},
		s.itemID,
		s.targetIdx,
		segIndex,
		target.Length,
		proof,
		s.budget,
		s.now,
		s.provider.crossLaneRecover,
	)
	if err != nil {
		return nil, err
	}
	if s.log != nil {
		s.log.Info("nntp: cross-lane rung-5 recovery served a damaged segment",
			"event", "nntp_crosslane_recovery_served",
			"blocks", result.blocks,
			"torrent_blocks", result.torrentBlocks,
			"http_blocks", result.httpBlocks,
			"span_bytes", len(result.data),
			"bytes_read", result.spent,
		)
	}
	return result.data, nil
}

type crossLaneSpanResult struct {
	data          []byte
	spent         int64
	blocks        int64
	torrentBlocks int
	httpBlocks    int
}

func recoverCrossLaneSpan(
	ctx context.Context,
	reader PAR2RepairReader,
	itemID string,
	fileIndex, segIndex int,
	fileSize int64,
	proof PAR2ProofDomain,
	budget PAR2RepairBudget,
	now func() time.Time,
	recover CrossLaneRecover,
) (crossLaneSpanResult, error) {
	var result crossLaneSpanResult
	if reader == nil || recover == nil || now == nil || !budget.Enabled() ||
		proof.SliceSize() <= 0 || proof.Length() != fileSize {
		return result, ErrCrossLaneAbstain
	}
	acct := &repairAccount{budget: budget, now: now, deadline: now().Add(budget.MaxDuration)}
	start, length, err := measureDamagedSegment(ctx, reader, fileIndex, segIndex, fileSize, acct)
	if err != nil {
		return result, err
	}
	if length > proof.SliceSize()*int64(archiveparser.MaxPAR2UnknownBlocks) {
		return result, fmt.Errorf("%w: damaged span exceeds the block bound", ErrCrossLaneAbstain)
	}
	end := start + length
	firstBlock := start / proof.SliceSize()
	lastBlock := (end - 1) / proof.SliceSize()
	result.data = make([]byte, 0, length)
	for block := firstBlock; block <= lastBlock; block++ {
		if err := acct.check(ctx); err != nil {
			return crossLaneSpanResult{}, err
		}
		blockProof, ok := proof.ProofAt(block * proof.SliceSize())
		if !ok {
			return crossLaneSpanResult{}, fmt.Errorf("%w: IFSC proof is absent", ErrCrossLaneAbstain)
		}
		if blockProof.Length > acct.remaining() {
			return crossLaneSpanResult{}, fmt.Errorf("%w: alternate block exceeds the remaining byte budget", ErrPAR2RepairAbstain)
		}
		recovered, err := recover(ctx, itemID, fileIndex, fileSize, blockProof)
		if err != nil {
			if ctx.Err() != nil {
				return crossLaneSpanResult{}, ctx.Err()
			}
			return crossLaneSpanResult{}, fmt.Errorf("%w: no verified alternate block", ErrCrossLaneAbstain)
		}
		if int64(len(recovered.Data)) != blockProof.Length {
			return crossLaneSpanResult{}, fmt.Errorf("%w: alternate block length disagrees", ErrCrossLaneAbstain)
		}
		digest, err := blockProof.CandidateDigest(ctx, recovered.Data)
		if err != nil || !blockProof.DigestEquals(digest) {
			return crossLaneSpanResult{}, fmt.Errorf("%w: alternate block failed IFSC verification", ErrCrossLaneAbstain)
		}
		if err := acct.spend(int64(len(recovered.Data))); err != nil {
			return crossLaneSpanResult{}, err
		}
		lo, hi := int64(0), blockProof.Length
		if block == firstBlock {
			lo = start - blockProof.Offset
		}
		if block == lastBlock {
			hi = end - blockProof.Offset
		}
		if lo < 0 || hi < lo || hi > int64(len(recovered.Data)) {
			return crossLaneSpanResult{}, fmt.Errorf("%w: alternate block span disagrees", ErrCrossLaneAbstain)
		}
		result.data = append(result.data, recovered.Data[lo:hi]...)
		switch recovered.Lane {
		case contentproof.LaneTorrent:
			result.torrentBlocks++
		case contentproof.LaneHTTP:
			result.httpBlocks++
		}
	}
	if int64(len(result.data)) != length {
		return crossLaneSpanResult{}, fmt.Errorf("%w: recovered segment length disagrees", ErrCrossLaneAbstain)
	}
	result.spent = acct.spent
	result.blocks = lastBlock - firstBlock + 1
	return result, nil
}

// OpenCrossLaneStream opens a hash-proven cross-lane byte stream covering the
// exact inclusive range [start, end] using this session's persisted PAR2 IFSC
// proof domain — requiring zero NNTP reads. It verifies at least the opening
// block before returning; any abstain returns rangecache.ErrStallFallbackUnavailable
// without having written any bytes.
func (s *par2RepairSession) OpenCrossLaneStream(ctx context.Context, start, end int64) (rangecache.VerifiedRangeStream, error) {
	if s == nil || s.provider == nil || s.provider.crossLaneRecover == nil || s.provider.crossLaneSlot == nil {
		return nil, rangecache.ErrStallFallbackUnavailable
	}
	if s.proof.SliceSize() <= 0 || s.proof.Length() <= 0 {
		return nil, rangecache.ErrStallFallbackUnavailable
	}
	if start < 0 || start >= s.proof.Length() {
		return nil, rangecache.ErrStallFallbackUnavailable
	}
	if end < 0 || end >= s.proof.Length() {
		end = s.proof.Length() - 1
	}
	if end < start {
		return nil, rangecache.ErrStallFallbackUnavailable
	}
	firstBlock := start / s.proof.SliceSize()
	lastBlock := end / s.proof.SliceSize()
	firstData, firstProof, firstLane, err := s.fetchVerifiedCrossLaneBlock(ctx, firstBlock)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, rangecache.ErrStallFallbackUnavailable
	}
	return &crossLaneRangeStream{
		session:    s,
		start:      start,
		end:        end,
		firstBlock: firstBlock,
		lastBlock:  lastBlock,
		firstData:  firstData,
		firstProof: firstProof,
		firstLane:  firstLane,
	}, nil
}

func (s *par2RepairSession) fetchVerifiedCrossLaneBlock(ctx context.Context, blockIdx int64) ([]byte, PAR2Proof, contentproof.Lane, error) {
	select {
	case s.provider.crossLaneSlot <- struct{}{}:
		defer func() { <-s.provider.crossLaneSlot }()
	case <-ctx.Done():
		return nil, PAR2Proof{}, "", ctx.Err()
	}
	blockProof, ok := s.proof.ProofAt(blockIdx * s.proof.SliceSize())
	if !ok {
		return nil, PAR2Proof{}, "", fmt.Errorf("%w: IFSC proof is absent", ErrCrossLaneAbstain)
	}
	recovered, err := s.provider.crossLaneRecover(ctx, s.itemID, s.targetIdx, s.proof.Length(), blockProof)
	if err != nil {
		if ctx.Err() != nil {
			return nil, PAR2Proof{}, "", ctx.Err()
		}
		return nil, PAR2Proof{}, "", fmt.Errorf("%w: no verified alternate block", ErrCrossLaneAbstain)
	}
	if int64(len(recovered.Data)) != blockProof.Length {
		return nil, PAR2Proof{}, "", fmt.Errorf("%w: alternate block length disagrees", ErrCrossLaneAbstain)
	}
	digest, err := blockProof.CandidateDigest(ctx, recovered.Data)
	if err != nil || !blockProof.DigestEquals(digest) {
		return nil, PAR2Proof{}, "", fmt.Errorf("%w: alternate block failed IFSC verification", ErrCrossLaneAbstain)
	}
	return recovered.Data, blockProof, recovered.Lane, nil
}

type crossLaneRangeStream struct {
	session    *par2RepairSession
	start      int64
	end        int64
	firstBlock int64
	lastBlock  int64
	firstData  []byte
	firstProof PAR2Proof
	firstLane  contentproof.Lane
}

func (rs *crossLaneRangeStream) StreamTo(ctx context.Context, w io.Writer) (int64, error) {
	if rs.session.log != nil {
		rs.session.log.Info("nntp: stall cross-lane fallback active",
			"event", "nntp_stall_crosslane_active",
			"lane", string(rs.firstLane),
			"start", rs.start,
			"end", rs.end,
			"blocks", rs.lastBlock-rs.firstBlock+1)
	}
	var written int64
	writeBlock := func(blockIdx int64, data []byte, proof PAR2Proof) error {
		lo := int64(0)
		hi := proof.Length
		if blockIdx == rs.firstBlock {
			lo = rs.start - proof.Offset
		}
		if blockIdx == rs.lastBlock {
			hi = (rs.end + 1) - proof.Offset
		}
		if lo < 0 || hi < lo || hi > int64(len(data)) {
			return fmt.Errorf("%w: alternate block span disagrees", ErrCrossLaneAbstain)
		}
		slice := data[lo:hi]
		if len(slice) == 0 {
			return nil
		}
		n, err := w.Write(slice)
		written += int64(n)
		if err != nil {
			return err
		}
		if n != len(slice) {
			return io.ErrShortWrite
		}
		return nil
	}
	if err := writeBlock(rs.firstBlock, rs.firstData, rs.firstProof); err != nil {
		return written, err
	}
	for block := rs.firstBlock + 1; block <= rs.lastBlock; block++ {
		if err := ctx.Err(); err != nil {
			return written, err
		}
		data, blockProof, _, err := rs.session.fetchVerifiedCrossLaneBlock(ctx, block)
		if err != nil {
			return written, err
		}
		if err := writeBlock(block, data, blockProof); err != nil {
			return written, err
		}
	}
	return written, nil
}
