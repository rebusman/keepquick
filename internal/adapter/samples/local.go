// Package samples открывает тестовые образцы только внутри каталога TESTDATA_DIR.
package samples

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"keepquick/internal/domain"
)

// LocalSampleSource открывает относительный путь без .. внутри настроенного каталога, учитывая
// символические ссылки и правила путей ОС.
type LocalSampleSource struct {
	dir string
}

// NewLocalSampleSource собирает источник образцов в каталоге dir.
func NewLocalSampleSource(dir string) *LocalSampleSource {
	return &LocalSampleSource{dir: dir}
}

// Open возвращает поток образца или domain.ErrFileNotFound для любого недопустимого пути.
func (s *LocalSampleSource) Open(ctx context.Context, name string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("samples: %w", err)
	}
	if s.dir == "" || name == "" || filepath.IsAbs(name) || hasDotDot(name) {
		return nil, domain.ErrFileNotFound
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return nil, domain.ErrFileNotFound
	}
	defer root.Close()
	info, err := root.Stat(name)
	if err != nil || !info.Mode().IsRegular() {
		return nil, domain.ErrFileNotFound
	}
	f, err := root.OpenFile(name, os.O_RDONLY|nonblock, 0)
	if err != nil {
		return nil, domain.ErrFileNotFound
	}
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, domain.ErrFileNotFound
	}
	return f, nil
}

func hasDotDot(name string) bool {
	return slices.Contains(strings.Split(filepath.ToSlash(name), "/"), "..")
}
