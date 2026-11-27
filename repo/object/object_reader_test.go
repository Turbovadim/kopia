package object

import (
	"context"
	cryptorand "crypto/rand"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/content"
)

// gatedContentReader counts fetches and, once a barrier is set, holds each fetch
// until that many of them are waiting, which only happens when they run concurrently.
type gatedContentReader struct {
	contentReader

	fetches atomic.Int32
	barrier atomic.Int32
	waiting atomic.Int32
	reached chan struct{}
}

func (c *gatedContentReader) GetContent(ctx context.Context, contentID content.ID) ([]byte, error) {
	c.fetches.Add(1)

	if n := c.barrier.Load(); n > 0 {
		if c.waiting.Add(1) == n {
			close(c.reached)
		}

		select {
		case <-c.reached:
		case <-time.After(10 * time.Second):
			return nil, errors.New("chunks were not fetched concurrently")
		}
	}

	return c.contentReader.GetContent(ctx, contentID)
}

func TestReaderReadAhead(t *testing.T) {
	ctx := testlogging.Context(t)
	_, _, om := setupTest(t, nil)

	data := make([]byte, 12<<20)
	cryptorand.Read(data)

	w := om.NewWriter(ctx, WriterOptions{})
	_, err := w.Write(data)
	require.NoError(t, err)

	oid, err := w.Result()
	require.NoError(t, err)

	cr := &gatedContentReader{contentReader: om.contentMgr, reached: make(chan struct{})}

	r, err := Open(ctx, cr, oid)
	require.NoError(t, err)

	chunks := len(r.(*objectReader).seekTable)
	require.Greater(t, chunks, 2*readAheadChunks)

	// ignore the fetch of the index
	cr.fetches.Store(0)

	// opening a chunk or seeking to one fetches just that chunk
	_, err = r.Read(make([]byte, 1))
	require.NoError(t, err)

	_, err = r.Seek(int64(len(data))/2, io.SeekStart)
	require.NoError(t, err)

	_, err = r.Seek(0, io.SeekStart)
	require.NoError(t, err)

	require.EqualValues(t, 3, cr.fetches.Load())

	// reading on into the next chunk fetches it together with the chunks after it
	cr.barrier.Store(readAheadChunks + 1)

	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, got)

	// and every chunk is still fetched exactly once
	require.EqualValues(t, 3+chunks-1, cr.fetches.Load())
}
