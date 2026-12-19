package usecase

import (
	"context"
	"fmt"
)

// DeleteMeeting — сценарий удаления встречи владельца.
type DeleteMeeting struct {
	meetings MeetingRepository
	tx       TxManager
}

// NewDeleteMeeting собирает сценарий удаления встречи.
func NewDeleteMeeting(meetings MeetingRepository, tx TxManager) *DeleteMeeting {
	return &DeleteMeeting{meetings: meetings, tx: tx}
}

// DeleteMeeting атомарно удаляет встречу и ставит задание очистки файла.
func (d *DeleteMeeting) DeleteMeeting(ctx context.Context, owner, id int64) error {
	err := d.tx.WithinTx(ctx, func(ctx context.Context) error {
		return d.meetings.Delete(ctx, owner, id)
	})
	if err != nil {
		return fmt.Errorf("delete meeting: %w", err)
	}
	return nil
}
