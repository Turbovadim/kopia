package manifest

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/kopia/kopia/internal/blobtesting"
	"github.com/kopia/kopia/internal/testlogging"
)

func TestRecoveryStaleCompactionDeletion(t *testing.T) {
	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	opts := ManagerOptions{AutoCompactionThreshold: 10000}
	a := newManagerForTesting(ctx, t, data, opts)
	id := addAndVerify(ctx, t, a, map[string]string{"type": "item"}, map[string]int{"a": 1})
	require.NoError(t, a.Flush(ctx))
	require.NoError(t, a.b.Flush(ctx))
	addAndVerify(ctx, t, a, map[string]string{"type": "item"}, map[string]int{"a": 2})
	require.NoError(t, a.Flush(ctx))
	require.NoError(t, a.b.Flush(ctx))
	b := newManagerForTesting(ctx, t, data, opts)
	_, err := b.GetMetadata(ctx, id)
	require.NoError(t, err)
	require.NoError(t, a.Delete(ctx, id))
	require.NoError(t, a.Flush(ctx))
	require.NoError(t, a.b.Flush(ctx))
	c := newManagerForTesting(ctx, t, data, opts)
	_, err = c.GetMetadata(ctx, id)
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, c.Compact(ctx))
	require.NoError(t, c.b.Flush(ctx))
	require.NoError(t, b.Compact(ctx))
	require.NoError(t, b.b.Flush(ctx))
	d := newManagerForTesting(ctx, t, data, opts)
	_, err = d.GetMetadata(ctx, id)
	require.ErrorIs(t, err, ErrNotFound)
	items, err := d.Find(ctx, nil)
	require.NoError(t, err)
	require.Len(t, items, 1)
}
