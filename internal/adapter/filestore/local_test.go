package filestore_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/filestore"
	"keepquick/internal/domain"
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
