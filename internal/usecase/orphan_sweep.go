package usecase

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// orphanSweepBatch ограничивает число файлов в пачке обхода и ключей в одной проверке ссылок.
const orphanSweepBatch = 500

// OrphanFileStore — файловые операции сверки: перечисление и идемпотентное удаление.
type OrphanFileStore interface {
	FileLister
	Delete(ctx context.Context, key string) error
}

// OrphanSweep удаляет файлы без встречи и задания очистки старше минимального возраста.
type OrphanSweep struct {
	files  OrphanFileStore
	refs   FileReferences
	clock  Clock
	minAge time.Duration
	logger *slog.Logger
}

// NewOrphanSweep собирает сценарий сверки с минимальным возрастом файла minAge.
func NewOrphanSweep(
	files OrphanFileStore, refs FileReferences, clock Clock, minAge time.Duration, logger *slog.Logger,
) *OrphanSweep {
	return &OrphanSweep{files: files, refs: refs, clock: clock, minAge: minAge, logger: logger}
}

// Sweep выполняет один проход и возвращает число удалённых файлов. Хранилище обходится пачками, поэтому
// память не растёт с числом файлов. Ошибка удаления или проверки ссылок одного файла не прерывает проход:
// остальные файлы обрабатываются, ошибки возвращаются вместе. Ссылки проверяются повторно
// непосредственно перед удалением, поэтому файл с новой ссылкой не удаляется.
func (s *OrphanSweep) Sweep(ctx context.Context) (int64, error) {
	cutoff := s.clock.Now().Add(-s.minAge)
	var deleted int64
	var errs []error
	err := s.files.List(ctx, orphanSweepBatch, func(listed []StoredFile) error {
		if err := ctx.Err(); err != nil {
			return err //nolint:wrapcheck // отмена оборачивается в Sweep
		}
		var candidates []string
		for _, f := range listed {
			if !f.ModTime.After(cutoff) {
				candidates = append(candidates, f.Key)
			}
		}
		if len(candidates) == 0 {
			return nil
		}
		n, batchErrs := s.sweepBatch(ctx, candidates)
		deleted += n
		errs = append(errs, batchErrs...)
		return nil
	})
	if err != nil {
		errs = append(errs, fmt.Errorf("list: %w", err))
	}
	if len(errs) > 0 {
		return deleted, fmt.Errorf("sweep orphan files: %w", errors.Join(errs...))
	}
	return deleted, nil
}

func (s *OrphanSweep) sweepBatch(ctx context.Context, batch []string) (int64, []error) {
	referenced, err := s.refs.ReferencedKeys(ctx, batch)
	if err != nil {
		return 0, []error{fmt.Errorf("check references: %w", err)}
	}
	var deleted int64
	var errs []error
	for _, key := range batch {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		if slices.Contains(referenced, key) {
			continue
		}
		again, checkErr := s.refs.ReferencedKeys(ctx, []string{key})
		if checkErr != nil {
			errs = append(errs, fmt.Errorf("recheck references: %w", checkErr))
			continue
		}
		if len(again) > 0 {
			continue
		}
		if delErr := s.files.Delete(ctx, key); delErr != nil {
			errs = append(errs, fmt.Errorf("delete file: %w", delErr))
			continue
		}
		deleted++
		if s.logger != nil {
			s.logger.InfoContext(ctx, "orphan file removed")
		}
	}
	return deleted, errs
}
