package samples_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/samples"
	"keepquick/internal/domain"
)

func TestOpenValidSample(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "standup.ogg"), []byte("audio bytes"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "sub"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "sub", "nested.ogg"), []byte("nested"), 0o600))
	src := samples.NewLocalSampleSource(dir)
	ctx := context.Background()

	rc, err := src.Open(ctx, "standup.ogg")
	require.NoError(t, err)
	data, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	require.Equal(t, "audio bytes", string(data))

	rc, err = src.Open(ctx, "sub/nested.ogg")
	require.NoError(t, err)
	require.NoError(t, rc.Close())
}

func TestOpenRejectedPaths(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "standup.ogg"), []byte("x"), 0o600))
	ctx := context.Background()

	cases := []struct {
		name string
		src  *samples.LocalSampleSource
		path string
	}{
		{"unset catalog", samples.NewLocalSampleSource(""), "standup.ogg"},
		{"missing file", samples.NewLocalSampleSource(dir), "absent.ogg"},
		{"absolute path", samples.NewLocalSampleSource(dir), filepath.Join(dir, "standup.ogg")},
		{"dotdot component", samples.NewLocalSampleSource(dir), "../standup.ogg"},
		{"dotdot nested", samples.NewLocalSampleSource(dir), "sub/../../standup.ogg"},
		{"empty name", samples.NewLocalSampleSource(dir), ""},
		{"missing catalog", samples.NewLocalSampleSource(filepath.Join(dir, "nope")), "standup.ogg"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rc, err := tc.src.Open(ctx, tc.path)
			require.ErrorIs(t, err, domain.ErrFileNotFound)
			require.Nil(t, rc)
		})
	}
}

func TestOpenCurrentAndVolumeRoot(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	const name = "standup.ogg"
	require.NoError(t, os.WriteFile(name, []byte("voice"), 0o600))
	root := filepath.VolumeName(dir) + string(os.PathSeparator)
	relative, err := filepath.Rel(root, filepath.Join(dir, name))
	require.NoError(t, err)
	for _, tc := range []struct{ root, name string }{{".", name}, {root, relative}} {
		f, openErr := samples.NewLocalSampleSource(tc.root).Open(t.Context(), tc.name)
		require.NoError(t, openErr)
		require.NoError(t, f.Close())
	}
}

func TestOpenSymlinkEscape(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.ogg")
	require.NoError(t, os.WriteFile(secret, []byte("secret"), 0o600))

	link := filepath.Join(dir, "escape.ogg")
	if err := os.Symlink(secret, link); err != nil {
		t.Skipf("symlinks unsupported on this platform: %v", err)
	}
	src := samples.NewLocalSampleSource(dir)
	rc, err := src.Open(context.Background(), "escape.ogg")
	require.ErrorIs(t, err, domain.ErrFileNotFound)
	require.Nil(t, rc)
}
