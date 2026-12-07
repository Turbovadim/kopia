package content

import (
	"context"
	"slices"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/internal/contentlog"
	"github.com/kopia/kopia/internal/contentparam"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/content/index"
	"github.com/kopia/kopia/repo/format"
	"github.com/kopia/kopia/repo/hashing"
)

const (
	// shortPackCoalesceGap merges nearby content ranges within the same pack into a single
	// GetBlob call, avoiding per-content round trips on high-latency or network filesystems.
	shortPackCoalesceGap = 2 << 20

	// maxShortPackSpanBytes bounds the memory held by one coalesced pack read.
	maxShortPackSpanBytes = 32 << 20
)

type packReadSpan struct {
	offset   int64
	end      int64
	contents []Info
}

func buildPackReadSpans(infos []Info) []packReadSpan {
	if len(infos) == 0 {
		return nil
	}

	sorted := append([]Info(nil), infos...)
	slices.SortFunc(sorted, func(a, b Info) int {
		if a.PackOffset < b.PackOffset {
			return -1
		}

		if a.PackOffset > b.PackOffset {
			return 1
		}

		return 0
	})

	spans := make([]packReadSpan, 0, 1)

	for _, ci := range sorted {
		start := int64(ci.PackOffset)
		end := start + int64(ci.PackedLength)

		if len(spans) > 0 {
			cur := &spans[len(spans)-1]
			newEnd := max(cur.end, end)

			if start-cur.end <= shortPackCoalesceGap && newEnd-cur.offset <= maxShortPackSpanBytes {
				cur.end = newEnd
				cur.contents = append(cur.contents, ci)

				continue
			}
		}

		spans = append(spans, packReadSpan{
			offset:   start,
			end:      end,
			contents: []Info{ci},
		})
	}

	return spans
}

// RewritePackContents rewrites the given contents from packID by reading coalesced byte ranges
// directly from blob storage (bypassing LRU disk caches) and copying AEAD-verified ciphertext
// straight into new packs when the format version matches.
func (bm *WriteManager) RewritePackContents(ctx context.Context, packID blob.ID, contents []Info, onResult func(Info, error)) {
	if len(contents) == 0 {
		return
	}

	mp, mperr := bm.format.GetMutableParameters(ctx)
	if mperr != nil {
		err := errors.Wrap(mperr, "mutable parameters")
		for _, ci := range contents {
			onResult(ci, err)
		}

		return
	}

	if mp.Version > maxUInt8 {
		err := errors.Errorf("invalid format version %v", mp.Version)
		for _, ci := range contents {
			onResult(ci, err)
		}

		return
	}

	var (
		direct   []Info
		fallback []Info
	)

	bm.mu.RLock()
	for _, ci := range contents {
		if ci.PackBlobID != packID || ci.PackedLength == 0 {
			fallback = append(fallback, ci)
			continue
		}

		if _, _, inOverlay := bm.getOverlayContentInfoReadLocked(ci.ContentID); inOverlay {
			fallback = append(fallback, ci)
			continue
		}

		direct = append(direct, ci)
	}
	bm.mu.RUnlock()

	for _, ci := range fallback {
		onResult(ci, bm.rewriteContent(ctx, ci.ContentID, false, mp))
	}

	if len(direct) == 0 {
		return
	}

	spans := buildPackReadSpans(direct)

	var (
		spanBuf   gather.WriteBuffer
		packedBuf gather.WriteBuffer
		verifyBuf gather.WriteBuffer
	)
	defer spanBuf.Close()
	defer packedBuf.Close()
	defer verifyBuf.Close()

	for _, sp := range spans {
		if err := ctx.Err(); err != nil {
			for _, ci := range sp.contents {
				onResult(ci, err)
			}

			continue
		}

		if err := bm.maybeFlushBasedOnTimeUnlocked(ctx); err != nil {
			err = errors.Wrap(err, "unable to flush old pending writes")
			for _, ci := range sp.contents {
				onResult(ci, err)
			}

			continue
		}

		spanBuf.Reset()

		if err := bm.st.GetBlob(ctx, packID, sp.offset, sp.end-sp.offset, &spanBuf); err != nil {
			if cerr := ctx.Err(); cerr != nil {
				for _, ci := range sp.contents {
					onResult(ci, cerr)
				}

				continue
			}

			for _, ci := range sp.contents {
				onResult(ci, bm.rewriteContent(ctx, ci.ContentID, false, mp))
			}

			continue
		}

		for _, ci := range sp.contents {
			if err := ctx.Err(); err != nil {
				onResult(ci, err)
				continue
			}

			err := bm.rewriteFromSpan(ctx, ci, sp.offset, &spanBuf, &packedBuf, &verifyBuf, mp)
			onResult(ci, err)
		}
	}
}

func (bm *WriteManager) rewriteFromSpan(
	ctx context.Context,
	ci Info,
	spanOffset int64,
	spanBuf, packedBuf, verifyBuf *gather.WriteBuffer,
	mp format.MutableParameters,
) error {
	contentlog.Log1(ctx, bm.log, "rewrite-content",
		contentparam.ContentID("contentID", ci.ContentID))

	relOff := int(int64(ci.PackOffset) - spanOffset)
	relLen := int(ci.PackedLength)

	if relOff < 0 || relLen <= 0 || relOff+relLen > spanBuf.Length() {
		return bm.rewriteContent(ctx, ci.ContentID, false, mp)
	}

	packedBuf.Reset()

	if err := spanBuf.AppendSectionTo(packedBuf, relOff, relLen); err != nil {
		return errors.Wrap(err, "unable to extract packed content from span")
	}

	canPassThrough := ci.FormatVersion == byte(mp.Version) &&
		ci.EncryptionKeyID == 0 &&
		!(ci.ContentID.HasPrefix() && mp.IndexVersion < index.Version2 && ci.CompressionHeaderID != NoCompression)

	if canPassThrough {
		var hashBuf [hashing.MaxHashSize]byte

		iv := getPackedContentIV(hashBuf[:0], ci.ContentID)

		bm.Stats.readContent(packedBuf.Length())
		verifyBuf.Reset()

		if err := bm.decryptAndVerify(packedBuf.Bytes(), iv, verifyBuf); err != nil {
			return errors.Wrapf(err, "invalid checksum at %v offset %v length %v/%v",
				ci.PackBlobID, ci.PackOffset, ci.PackedLength, packedBuf.Length())
		}

		return bm.appendEncryptedToPackUnlocked(
			ctx,
			ci.ContentID,
			packedBuf.Bytes(),
			ci.OriginalLength,
			ci.Deleted,
			ci.CompressionHeaderID,
			ci.TimestampSeconds,
			mp,
		)
	}

	verifyBuf.Reset()

	if err := bm.decryptContentAndVerify(packedBuf.Bytes(), ci, verifyBuf); err != nil {
		return errors.Wrap(err, "unable to decrypt content for rewrite")
	}

	return bm.addToPackUnlocked(ctx, ci.ContentID, verifyBuf.Bytes(), ci.Deleted, ci.CompressionHeaderID, ci.TimestampSeconds, mp)
}
