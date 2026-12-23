package samples_test

import (
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/samples"
	"keepquick/internal/domain"
)

func TestOpenRefusesFIFO(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, syscall.Mkfifo(filepath.Join(dir, "sample.ogg"), 0o600))
	f, err := samples.NewLocalSampleSource(dir).Open(t.Context(), "sample.ogg")
	require.ErrorIs(t, err, domain.ErrFileNotFound)
	require.Nil(t, f)
}
