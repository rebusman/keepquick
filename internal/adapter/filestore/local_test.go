package filestore_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/filestore"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type errReader struct{}

func (errReader) Read(p []byte) (int, error) {
	return copy(p, []byte("partial")), errors.New("read failed")
}

func TestOpenRecordingBySystemKey(t *testing.T) {
	dir := t.TempDir()
	store := filestore.NewLocalFileStore(dir)
	const key = "1234567890abcdef1234567890abcdef"
	require.NoError(t, store.Save(t.Context(), key, strings.NewReader("recording")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("private"), 0o600))

	stream, err := store.Open(t.Context(), key)
	require.NoError(t, err)
	defer stream.Close()
	data, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.Equal(t, "recording", string(data))
	missing, missingErr := store.Open(t.Context(), "1234567890abcdef1234567890abcdee")
	require.ErrorIs(t, missingErr, domain.ErrFileNotFound)
	require.Nil(t, missing)

	for _, invalid := range []string{"notes.txt", "../notes.txt", filepath.Join(dir, key)} {
		invalidStream, openErr := store.Open(t.Context(), invalid)
		require.Error(t, openErr)
		require.Nil(t, invalidStream)
	}
}

func TestSaveAndDelete(t *testing.T) {
	dir := t.TempDir()
	store := filestore.NewLocalFileStore(dir)
	ctx := context.Background()

	require.NoError(t, store.Save(ctx, "system-key-1", strings.NewReader("hello recording")))
	data, err := os.ReadFile(filepath.Join(dir, "system-key-1"))
	require.NoError(t, err)
	require.Equal(t, "hello recording", string(data))

	require.NoError(t, store.Delete(ctx, "system-key-1"))
	_, err = os.Stat(filepath.Join(dir, "system-key-1"))
	require.True(t, os.IsNotExist(err))
	require.NoError(t, store.Delete(ctx, "system-key-1"))
}

func TestSavePartialCleanup(t *testing.T) {
	dir := t.TempDir()
	store := filestore.NewLocalFileStore(dir)

	err := store.Save(context.Background(), "partial-key", errReader{})
	require.Error(t, err)
	_, statErr := os.Stat(filepath.Join(dir, "partial-key"))
	require.True(t, os.IsNotExist(statErr), "partial file must be removed on read error")
}

func TestSaveDeleteRejectRootEscape(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "store")
	outside := filepath.Join(base, "outside.txt")
	require.NoError(t, os.WriteFile(outside, []byte("secret"), 0o600))
	store := filestore.NewLocalFileStore(dir)
	require.NoError(t, store.Save(t.Context(), "1234567890abcdef1234567890abcdef", strings.NewReader("x")))

	require.Error(t, store.Save(t.Context(), "../escaped.bin", strings.NewReader("x")))
	require.NoFileExists(t, filepath.Join(base, "escaped.bin"))
	require.Error(t, store.Delete(t.Context(), "../outside.txt"))
	require.FileExists(t, outside)
	require.NoError(t, store.Delete(t.Context(), "missing"))
}

func TestListReturnsOnlySystemKeyFiles(t *testing.T) {
	dir := t.TempDir()
	store := filestore.NewLocalFileStore(dir)
	const key = "1234567890abcdef1234567890abcdef"
	require.NoError(t, store.Save(t.Context(), key, strings.NewReader("recording")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("private"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, key+".tmp"), []byte("partial"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "fedcba0987654321fedcba0987654321"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "fedcba0987654321fedcba0987654321", key), nil, 0o600))

	files, err := collectList(t, store, 10)

	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Equal(t, key, files[0].Key)
	require.WithinDuration(t, time.Now(), files[0].ModTime, time.Minute)
}

func TestListMissingDirectoryIsEmpty(t *testing.T) {
	store := filestore.NewLocalFileStore(filepath.Join(t.TempDir(), "absent"))

	files, err := collectList(t, store, 10)

	require.NoError(t, err)
	require.Empty(t, files)
}

func TestListRespectsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := filestore.NewLocalFileStore(t.TempDir()).List(ctx, 10, func([]usecase.StoredFile) error { return nil })

	require.ErrorIs(t, err, context.Canceled)
}

func collectList(t *testing.T, store *filestore.LocalFileStore, batch int) ([]usecase.StoredFile, error) {
	t.Helper()
	var all []usecase.StoredFile
	err := store.List(t.Context(), batch, func(files []usecase.StoredFile) error {
		all = append(all, files...)
		return nil
	})
	return all, err
}

func TestListYieldsBoundedBatches(t *testing.T) {
	dir := t.TempDir()
	store := filestore.NewLocalFileStore(dir)
	for i := range 5 {
		key := strings.Repeat(string(rune('a'+i)), 32)
		require.NoError(t, store.Save(t.Context(), key, strings.NewReader("x")))
	}
	var sizes []int

	err := store.List(t.Context(), 2, func(files []usecase.StoredFile) error {
		sizes = append(sizes, len(files))
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, []int{2, 2, 1}, sizes)
}

func TestListStopsOnCallbackError(t *testing.T) {
	store := filestore.NewLocalFileStore(t.TempDir())
	require.NoError(t, store.Save(t.Context(), strings.Repeat("a", 32), strings.NewReader("x")))
	boom := errors.New("stop")

	err := store.List(t.Context(), 1, func([]usecase.StoredFile) error { return boom })

	require.ErrorIs(t, err, boom)
}
