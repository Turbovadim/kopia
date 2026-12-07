package content

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/blobtesting"
	"github.com/kopia/kopia/internal/epoch"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/compression"
	"github.com/kopia/kopia/repo/content/index"
	"github.com/kopia/kopia/repo/format"
)

func TestBuildPackReadSpans(t *testing.T) {
	t.Parallel()

	infos := []Info{
		{PackOffset: 5 << 20, PackedLength: 100},
		{PackOffset: 100, PackedLength: 50},
		{PackOffset: 150, PackedLength: 200},
		{PackOffset: 5<<20 + 200, PackedLength: 300},
	}

	spans := buildPackReadSpans(infos)
	require.Len(t, spans, 2)

	require.EqualValues(t, 100, spans[0].offset)
	require.EqualValues(t, 350, spans[0].end)
	require.Len(t, spans[0].contents, 2)

	require.EqualValues(t, 5<<20, spans[1].offset)
	require.EqualValues(t, 5<<20+500, spans[1].end)
	require.Len(t, spans[1].contents, 2)
}

type countingGetStorage struct {
	blob.Storage
	getBlobCount atomic.Int32
}

func (s *countingGetStorage) GetBlob(ctx context.Context, id blob.ID, offset, length int64, output blob.OutputBuffer) error {
	s.getBlobCount.Add(1)

	return s.Storage.GetBlob(ctx, id, offset, length, output)
}

func TestRewritePackContents_CoalescesReadsAndPreservesData(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	st := &countingGetStorage{Storage: blobtesting.NewMapStorage(data, nil, nil)}
	cacheDir := testutil.TempDirectory(t)

	bm, err := NewManagerForTesting(ctx, st, mustCreateFormatProvider(t, &format.ContentFormat{
		Hash:            "HMAC-SHA256-128",
		Encryption:      "AES256-GCM-HMAC-SHA256",
		HMACSecret:      []byte("foo"),
		MasterKey:       []byte("0123456789abcdef0123456789abcdef"),
		Version:         2,
		MaxPackSize:     maxPackSize,
		IndexVersion:    index.Version2,
		EpochParameters: epoch.DefaultParameters(),
	}), &CachingOptions{
		CacheDirectory:         cacheDir,
		ContentCacheSizeBytes:  10 << 20,
		MetadataCacheSizeBytes: 10 << 20,
		HMACSecret:             []byte("hmac-secret"),
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { bm.CloseShared(testlogging.ContextForCleanup(t)) })

	want := map[ID][]byte{}

	for i := range 20 {
		payload := []byte(fmt.Sprintf("compressible-payload-%04d-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", i))
		cid, werr := bm.WriteContent(ctx, gather.FromSlice(payload), "", compression.HeaderZstdFastest)
		require.NoError(t, werr)

		want[cid] = payload
	}

	require.NoError(t, bm.Flush(ctx))

	var pack PackInfo

	require.NoError(t, bm.IteratePacks(ctx, IteratePackOptions{
		Prefixes:            []blob.ID{"p"},
		IncludeContentInfos: true,
	}, func(pi PackInfo) error {
		pack = pi
		return nil
	}))
	require.Len(t, pack.ContentInfos, 20)

	st.getBlobCount.Store(0)

	var rewritten int

	bm.RewritePackContents(ctx, pack.PackID, pack.ContentInfos, func(_ Info, err error) {
		require.NoError(t, err)
		rewritten++
	})
	require.Equal(t, 20, rewritten)
	// All 20 contents from the pack should have been read in a single coalesced GetBlob call.
	require.EqualValues(t, 1, st.getBlobCount.Load())

	require.NoError(t, bm.Flush(ctx))

	for cid, expected := range want {
		info, ierr := bm.ContentInfo(ctx, cid)
		require.NoError(t, ierr)
		require.NotEqual(t, pack.PackID, info.PackBlobID, "content should have moved to a new pack")

		got, gerr := bm.GetContent(ctx, cid)
		require.NoError(t, gerr)
		require.Equal(t, expected, got)
	}
}

func TestRewritePackContents_DetectsCorruptedCiphertext(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	st := blobtesting.NewMapStorage(data, nil, nil)

	bm, err := NewManagerForTesting(ctx, st, mustCreateFormatProvider(t, &format.ContentFormat{
		Hash:            "HMAC-SHA256-128",
		Encryption:      "AES256-GCM-HMAC-SHA256",
		HMACSecret:      []byte("foo"),
		MasterKey:       []byte("0123456789abcdef0123456789abcdef"),
		Version:         2,
		MaxPackSize:     maxPackSize,
		IndexVersion:    index.Version2,
		EpochParameters: epoch.DefaultParameters(),
	}), nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { bm.CloseShared(testlogging.ContextForCleanup(t)) })

	cid, err := bm.WriteContent(ctx, gather.FromSlice([]byte("secret-content-bytes")), "", NoCompression)
	require.NoError(t, err)
	require.NoError(t, bm.Flush(ctx))

	ci, err := bm.ContentInfo(ctx, cid)
	require.NoError(t, err)

	// Flip a byte inside the content ciphertext in storage.
	raw := append([]byte(nil), data[ci.PackBlobID]...)
	raw[ci.PackOffset] ^= 0xff
	data[ci.PackBlobID] = raw

	var gotErr error

	bm.RewritePackContents(ctx, ci.PackBlobID, []Info{ci}, func(_ Info, err error) {
		gotErr = err
	})
	require.Error(t, gotErr)
}
