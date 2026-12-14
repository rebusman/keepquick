// Package filestore хранит файлы записей в закрытом локальном каталоге.
package filestore

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"keepquick/internal/domain"
)

// LocalFileStore сохраняет поток под системным ключом вне публичных каталогов.
type LocalFileStore struct {
	dir string
}

// NewLocalFileStore собирает хранилище в каталоге dir.
func NewLocalFileStore(dir string) *LocalFileStore {
	return &LocalFileStore{dir: dir}
}

// Save записывает поток в файл под ключом; при ошибке чтения удаляет частичный файл.
func (s *LocalFileStore) Save(ctx context.Context, key string, stream io.Reader) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("filestore: %w", err)
	}
	path := filepath.Join(s.dir, key)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("filestore: create dir: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("filestore: create file: %w", err)
	}
	_, copyErr := io.Copy(f, stream)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(path)
		return fmt.Errorf("filestore: write file: %w", copyErr)
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return fmt.Errorf("filestore: close file: %w", closeErr)
	}
	return nil
}

// Delete удаляет файл ключа; отсутствие файла не считается ошибкой (идемпотентная компенсация).
func (s *LocalFileStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("filestore: %w", err)
	}
	if err := os.Remove(filepath.Join(s.dir, key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("filestore: delete file: %w", err)
	}
	return nil
}

// Open открывает сохранённую запись по системному ключу внутри каталога хранилища.
func (s *LocalFileStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("filestore: %w", err)
	}
	var decoded [16]byte
	if len(key) != hex.EncodedLen(len(decoded)) {
		return nil, domain.ErrFileNotFound
	}
	if _, err := hex.Decode(decoded[:], []byte(key)); err != nil {
		return nil, domain.ErrFileNotFound
	}
	root, err := os.OpenRoot(s.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, domain.ErrFileNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("filestore: open root: %w", err)
	}
	defer root.Close()
	info, err := root.Lstat(key)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, domain.ErrFileNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("filestore: stat recording: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, domain.ErrFileNotFound
	}
	file, err := root.Open(key)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, domain.ErrFileNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("filestore: open recording: %w", err)
	}
	return file, nil
}
