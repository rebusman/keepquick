package postgres

import (
	"context"
	"fmt"
	"time"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// Stats читает счётчики и возраст самой старой незавершённой задачи одним снимком БД.
func (r *JobRepository) Stats(ctx context.Context) (usecase.QueueStats, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `SELECT status, count(*),
		COALESCE(GREATEST(0, EXTRACT(EPOCH FROM (statement_timestamp() -
		min(min(created_at)) FILTER (WHERE status NOT IN ('completed','failed')) OVER ()))), 0)::float8
		FROM jobs GROUP BY status`)
	if err != nil {
		return usecase.QueueStats{}, fmt.Errorf("postgres: queue stats: %w", err)
	}
	defer rows.Close()
	stats := usecase.QueueStats{ByStatus: make(map[domain.JobStatus]int64)}
	for rows.Next() {
		var status string
		var count int64
		var age float64
		if err = rows.Scan(&status, &count, &age); err != nil {
			return usecase.QueueStats{}, fmt.Errorf("postgres: scan queue stats: %w", err)
		}
		stats.ByStatus[domain.JobStatus(status)] = count
		stats.OldestUnfinishedAge = time.Duration(age * float64(time.Second))
	}
	if err = rows.Err(); err != nil {
		return usecase.QueueStats{}, fmt.Errorf("postgres: read queue stats: %w", err)
	}
	return stats, nil
}
