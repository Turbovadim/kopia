package restore

import (
	"archive/tar"
	"bytes"
	"fmt"
	"io"
	"math"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/mockfs"
	"github.com/kopia/kopia/internal/testlogging"
)

type bufferCloser struct{ bytes.Buffer }

func (*bufferCloser) Close() error { return nil }

type emptyFile struct{ *bytes.Reader }

func (emptyFile) Close() error { return nil }

func TestTarOutputParallel(t *testing.T) {
	ctx := testlogging.Context(t)

	root := mockfs.NewDirectory()
	want := map[string][]byte{}

	addFile := func(dir *mockfs.Directory, dirPath, name string, size int) {
		p := path.Join(dirPath, name)
		content := bytes.Repeat([]byte(p+"\n"), size/len(p)+1)[:size]

		dir.AddFile(name, content, 0o644)

		want[p] = content
	}

	for d := range 20 {
		dirPath := fmt.Sprintf("d%v", d)
		dir := root.AddDir(dirPath, 0o755)
		sub := dir.AddDir("sub", 0o755)

		for f := range 20 {
			addFile(dir, dirPath, fmt.Sprintf("f%v", f), 100+f)
			addFile(sub, dirPath+"/sub", fmt.Sprintf("f%v", f), 1000+f)
		}
	}

	addFile(root, "", "empty", 0)
	addFile(root, "", "large", tarReadAheadSize+12345)
	root.AddSymlink("link", "d0/f0", 0o777)

	// Each gate file only opens once the other one is being opened too,
	// which never happens when files are read one at a time.
	var gatesOpening atomic.Int32

	bothOpening := make(chan struct{})

	for _, name := range []string{"gate1", "gate2"} {
		root.AddFileWithSource(name, 0o644, func() (mockfs.ReaderSeekerCloser, error) {
			if gatesOpening.Add(1) == 2 {
				close(bothOpening)
			}

			select {
			case <-bothOpening:
				return emptyFile{bytes.NewReader(nil)}, nil
			case <-time.After(10 * time.Second):
				return nil, errors.New("files were not read concurrently")
			}
		})

		want[name] = nil
	}

	var out bufferCloser

	st, err := Entry(ctx, nil, NewTarOutput(&out), root, Options{Parallel: 8, RestoreDirEntryAtDepth: math.MaxInt32})
	require.NoError(t, err)
	require.EqualValues(t, len(want), st.RestoredFileCount)

	dirs := map[string]bool{".": true}
	symlinks := 0

	for tr := tar.NewReader(&out); ; {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		require.NoError(t, err)

		name := strings.TrimSuffix(h.Name, "/")
		require.True(t, dirs[path.Dir(name)], "%v was written before its parent directory", name)

		switch h.Typeflag {
		case tar.TypeDir:
			dirs[name] = true

		case tar.TypeSymlink:
			require.Equal(t, "d0/f0", h.Linkname)

			symlinks++

		default:
			got, err := io.ReadAll(tr)
			require.NoError(t, err)

			content, ok := want[name]
			require.True(t, ok, "unexpected or duplicate file %v", name)
			require.True(t, bytes.Equal(content, got), "wrong contents of %v", name)

			delete(want, name)
		}
	}

	require.Empty(t, want, "files missing from the archive")
	require.Equal(t, 1, symlinks)
}
