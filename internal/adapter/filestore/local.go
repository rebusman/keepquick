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
	"keepquick/internal/usecase"
)

var _ usecase.OrphanFileStore = (*LocalFileStore)(nil)

const (
	dirMode  = 0o700
	fileMode = 0o600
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
	if err := os.MkdirAll(s.dir, dirMode); err != nil {
		return fmt.Errorf("filestore: create dir: %w", err)
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return fmt.Errorf("filestore: open root: %w", err)
	}
	defer root.Close()
	if dir := filepath.Dir(key); dir != "." {
		if err = root.MkdirAll(dir, dirMode); err != nil {
			return fmt.Errorf("filestore: create dir: %w", err)
		}
	}
	f, err := root.OpenFile(key, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fileMode)
	if err != nil {
		return fmt.Errorf("filestore: create file: %w", err)
	}
	_, copyErr := io.Copy(f, stream)
	closeErr := f.Close()
	if copyErr != nil {
		_ = root.Remove(key)
		return fmt.Errorf("filestore: write file: %w", copyErr)
	}
	if closeErr != nil {
		_ = root.Remove(key)
		return fmt.Errorf("filestore: close file: %w", closeErr)
	}
	return nil
}

// Delete удаляет файл ключа; отсутствие файла не считается ошибкой (идемпотентная компенсация).
func (s *LocalFileStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("filestore: %w", err)
	}
	root, err := os.OpenRoot(s.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("filestore: open root: %w", err)
	}
	defer root.Close()
	if err = root.Remove(key); err != nil && !errors.Is(err, fs.ErrNotExist) {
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

// List передаёт сведения о файлах в yield партиями.
func (s *LocalFileStore) List(ctx context.Context, batch int, yield func([]usecase.StoredFile) error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("filestore: %w", err)
	}
	root, err := os.OpenRoot(s.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("filestore: open root: %w", err)
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("filestore: open dir: %w", err)
	}
	defer dir.Close()
	for {
		if err = ctx.Err(); err != nil {
			return fmt.Errorf("filestore: %w", err)
		}
		entries, readErr := dir.ReadDir(max(batch, 1))
		files, statErr := storedFiles(entries)
		if statErr != nil {
			return statErr
		}
		if len(files) > 0 {
			if err = yield(files); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return fmt.Errorf("filestore: list dir: %w", readErr)
		}
	}
}

func storedFiles(entries []fs.DirEntry) ([]usecase.StoredFile, error) {
	files := make([]usecase.StoredFile, 0, len(entries))
	for _, entry := range entries {
		if !isStorageKey(entry.Name()) || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("filestore: stat file: %w", err)
		}
		files = append(files, usecase.StoredFile{Key: entry.Name(), ModTime: info.ModTime()})
	}
	return files, nil
}
func isStorageKey(name string) bool {
	var decoded [16]byte
	if len(name) != hex.EncodedLen(len(decoded)) {
		return false
	}
	_, err := hex.Decode(decoded[:], []byte(name))
	return err == nil
}
