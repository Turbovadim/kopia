package index

import (
	"container/heap"
	stderrors "errors"
	"sync"

	"github.com/pkg/errors"
)

// Merged is an implementation of Index that transparently merges returns from underlying Indexes.
type Merged []Index

// ApproximateCount implements Index interface.
func (m Merged) ApproximateCount() int {
	c := 0

	for _, ndx := range m {
		c += ndx.ApproximateCount()
	}

	return c
}

// Close closes all underlying indexes.
func (m Merged) Close() error {
	var err error

	for _, ndx := range m {
		err = stderrors.Join(err, ndx.Close())
	}

	return errors.Wrap(err, "closing index shards")
}

func contentInfoGreaterThanStruct(a, b *Info) bool {
	if l, r := a.TimestampSeconds, b.TimestampSeconds; l != r {
		// different timestamps, higher one wins
		return l > r
	}

	if l, r := a.Deleted, b.Deleted; l != r {
		// non-deleted is greater than deleted.
		return !a.Deleted
	}

	// both same time, both deleted, we must ensure we always resolve to the same pack blob.
	// since pack blobs are random and unique, simple lexicographic ordering will suffice.
	return a.PackBlobID > b.PackBlobID
}

// GetInfo returns information about a single content. If a content is not found, returns (false,nil).
func (m Merged) GetInfo(id ID, result *Info) (bool, error) {
	var (
		found bool
		tmp   Info
	)

	for _, ndx := range m {
		ok, err := ndx.GetInfo(id, &tmp)
		if err != nil {
			return false, errors.Wrapf(err, "error getting id %v from index shard", id)
		}

		if !ok {
			continue
		}

		if !found || contentInfoGreaterThanStruct(&tmp, result) {
			*result = tmp
			found = true
		}
	}

	return found, nil
}

type indexCursor interface {
	next(out *Info) (bool, error)
	close()
}

type cursorOpener interface {
	openCursor(r IDRange) (indexCursor, error)
}

type chanCursor struct {
	ch   <-chan Info
	done chan bool
	wg   *sync.WaitGroup
}

func openChanCursor(r IDRange, ndx Index) indexCursor {
	done := make(chan bool)
	wg := &sync.WaitGroup{}
	wg.Add(1)

	return &chanCursor{
		ch:   iterateChan(r, ndx, done, wg),
		done: done,
		wg:   wg,
	}
}

func (c *chanCursor) next(out *Info) (bool, error) {
	it, ok := <-c.ch
	if !ok {
		return false, nil
	}

	*out = it

	return true, nil
}

func (c *chanCursor) close() {
	close(c.done)
	c.wg.Wait()
}

type nextInfo struct {
	it  Info
	cur indexCursor
}

//nolint:recvcheck
type nextInfoHeap []*nextInfo

func (h nextInfoHeap) Len() int { return len(h) }
func (h nextInfoHeap) Less(i, j int) bool {
	if a, b := h[i].it.ContentID, h[j].it.ContentID; a != b {
		return a.less(b)
	}

	return !contentInfoGreaterThanStruct(&h[i].it, &h[j].it)
}

func (h nextInfoHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *nextInfoHeap) Push(x any) {
	*h = append(*h, x.(*nextInfo)) //nolint:forcetypeassert
}

func (h *nextInfoHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]

	return x
}

func iterateChan(r IDRange, ndx Index, done chan bool, wg *sync.WaitGroup) <-chan Info {
	ch := make(chan Info, 1)

	go func() {
		defer wg.Done()
		defer close(ch)

		_ = ndx.Iterate(r, func(i Info) error {
			select {
			case <-done:
				return errors.New("end of iteration")
			case ch <- i:
				return nil
			}
		})
	}()

	return ch
}

// Iterate invokes the provided callback for all unique content IDs in the underlying sources until either
// all contents have been visited or until an error is returned by the callback.
func (m Merged) Iterate(r IDRange, cb func(i Info) error) error {
	if len(m) == 0 {
		return nil
	}

	if len(m) == 1 {
		return m[0].Iterate(r, cb)
	}

	cursors := make([]indexCursor, 0, len(m))
	defer func() {
		for _, cur := range cursors {
			cur.close()
		}
	}()

	minHeap := make(nextInfoHeap, 0, len(m))

	for _, ndx := range m {
		var (
			cur indexCursor
			err error
		)

		if co, ok := ndx.(cursorOpener); ok {
			cur, err = co.openCursor(r)
			if err != nil {
				return err
			}
		} else {
			cur = openChanCursor(r, ndx)
		}

		cursors = append(cursors, cur)

		var it Info

		ok, err := cur.next(&it)
		if err != nil {
			return err
		}

		if ok {
			minHeap = append(minHeap, &nextInfo{it: it, cur: cur})
		}
	}

	heap.Init(&minHeap)

	var (
		havePendingItem bool
		pendingItem     Info
	)

	for len(minHeap) > 0 {
		top := minHeap[0]

		if !havePendingItem || pendingItem.ContentID != top.it.ContentID {
			if havePendingItem {
				if err := cb(pendingItem); err != nil {
					return err
				}
			}

			pendingItem = top.it
			havePendingItem = true
		} else if contentInfoGreaterThanStruct(&top.it, &pendingItem) {
			pendingItem = top.it
		}

		ok, err := top.cur.next(&top.it)
		if err != nil {
			return err
		}

		if ok {
			heap.Fix(&minHeap, 0)
		} else {
			heap.Pop(&minHeap)
		}
	}

	if havePendingItem {
		return cb(pendingItem)
	}

	return nil
}

var _ Index = (*Merged)(nil)
