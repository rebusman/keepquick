package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/usecase"
)

// FileReferenceRepository проверяет, ссылается ли на ключ файла встреча или задание очистки.
type FileReferenceRepository struct {
	pool *pgxpool.Pool
}

var _ usecase.FileReferences = (*FileReferenceRepository)(nil)

// NewFileReferenceRepository собирает репозиторий ссылок на файлы.
func NewFileReferenceRepository(pool *pgxpool.Pool) *FileReferenceRepository {
	return &FileReferenceRepository{pool: pool}
}

// ReferencedKeys возвращает подмножество keys, на которое ссылается встреча или задание очистки.
func (r *FileReferenceRepository) ReferencedKeys(ctx context.Context, keys []string) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
        SELECT file_key FROM meetings WHERE file_key = ANY($1)
        UNION
        SELECT file_key FROM file_cleanup_jobs WHERE file_key = ANY($1)`, keys)
	if err != nil {
		return nil, fmt.Errorf("postgres: referenced file keys: %w", err)
	}
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("postgres: read referenced file keys: %w", err)
	}
	return found, nil
}
