package indexblob

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/blobcrypto"
	"github.com/kopia/kopia/internal/blobtesting"
	"github.com/kopia/kopia/internal/clock"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/content/index"
	"github.com/kopia/kopia/repo/encryption"
	"github.com/kopia/kopia/repo/format"
	"github.com/kopia/kopia/repo/hashing"
)

type staticFormatOptions struct {
	mp format.MutableParameters
}

func (s staticFormatOptions) GetMutableParameters(context.Context) (format.MutableParameters, error) {
	return s.mp, nil
}

type countingReadStorage struct {
	blob.Storage
	getCalls atomic.Int32
}

func (s *countingReadStorage) GetBlob(ctx context.Context, id blob.ID, offset, length int64, output blob.OutputBuffer) error {
	s.getCalls.Add(1)

	return s.Storage.GetBlob(ctx, id, offset, length, output)
}

func TestManagerV1_CompactEpoch_ReusesLocalIndexAndFallsBackToStorage(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	st := &countingReadStorage{Storage: blobtesting.NewMapStorage(data, nil, nil)}

	f := &format.ContentFormat{
		Hash:       hashing.DefaultAlgorithm,
		Encryption: encryption.DefaultAlgorithm,
	}
	hf, err := hashing.CreateHashFunc(f)
	require.NoError(t, err)
	enc, err := encryption.CreateEncryptor(f)
	require.NoError(t, err)

	em := NewEncryptionManager(st, blobcrypto.StaticCrypter{Hash: hf, Encryption: enc}, nil, nil)
	mgr := NewManagerV1(st, em, nil, clock.Now, staticFormatOptions{
		mp: format.MutableParameters{
			Version:      2,
			IndexVersion: index.Version2,
		},
	}, nil)

	buildIndexBytes := func(cidStr string, packID blob.ID) []byte {
		cid, perr := index.ParseID(cidStr)
		require.NoError(t, perr)

		b := index.Builder{}
		b.Add(index.Info{
			ContentID:        cid,
			PackBlobID:       packID,
			TimestampSeconds: 100,
			PackedLength:     64,
			OriginalLength:   32,
			FormatVersion:    2,
		})

		var buf bytes.Buffer
		require.NoError(t, b.Build(&buf, index.Version2))

		return buf.Bytes()
	}

	raw1 := buildIndexBytes("aabbcc01", "p1")
	raw2 := buildIndexBytes("aabbcc02", "p2")

	bm1, err := em.EncryptAndWriteBlob(ctx, gather.FromSlice(raw1), "xn0_", "s1-c1")
	require.NoError(t, err)

	bm2, err := em.EncryptAndWriteBlob(ctx, gather.FromSlice(raw2), "xn0_", "s2-c1")
	require.NoError(t, err)

	// Only bm1 is available locally; bm2 must fall back to storage GetBlob.
	mgr.SetLocalIndexOpener(func(_ context.Context, blobID blob.ID) (index.Index, error) {
		if blobID == bm1.BlobID {
			return index.Open(raw1, nil, enc.Overhead)
		}

		return nil, errors.New("not cached")
	})

	st.getCalls.Store(0)

	require.NoError(t, mgr.CompactEpoch(ctx, []blob.ID{bm1.BlobID, bm2.BlobID}, "xs0_"))

	// Only bm2 should have been fetched from storage.
	require.EqualValues(t, 1, st.getCalls.Load())

	outBlobs, err := blob.ListAllBlobs(ctx, st, "xs0_")
	require.NoError(t, err)
	require.Len(t, outBlobs, 1)

	var outDecrypted gather.WriteBuffer
	defer outDecrypted.Close()

	require.NoError(t, em.GetEncryptedBlob(ctx, outBlobs[0].BlobID, &outDecrypted))

	outNdx, err := index.Open(outDecrypted.ToByteSlice(), nil, enc.Overhead)
	require.NoError(t, err)
	defer outNdx.Close()

	var gotIDs []string
	require.NoError(t, outNdx.Iterate(index.AllIDs, func(i index.Info) error {
		gotIDs = append(gotIDs, i.ContentID.String())
		return nil
	}))
	require.Equal(t, []string{"aabbcc01", "aabbcc02"}, gotIDs)
}
