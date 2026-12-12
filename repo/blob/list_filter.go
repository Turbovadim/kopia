package blob

import "context"

type listFilterKey struct{}

// WithListFilter returns a context that allows ListBlobs to skip blobs for which keep returns false.
// The filter is a hint: providers may still return such blobs, so callers must keep filtering on their own.
// Providers that fetch metadata per blob (such as filesystem) use it to avoid metadata reads for blobs
// the caller would discard. The filter may be called concurrently.
// A nil keep clears a filter set further up the context chain.
func WithListFilter(ctx context.Context, keep func(ID) bool) context.Context {
	return context.WithValue(ctx, listFilterKey{}, keep)
}

// ListFilterFromContext returns the filter set by WithListFilter or nil.
func ListFilterFromContext(ctx context.Context) func(ID) bool {
	keep, _ := ctx.Value(listFilterKey{}).(func(ID) bool)

	return keep
}
