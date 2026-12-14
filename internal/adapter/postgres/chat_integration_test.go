//go:build integration

package postgres_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func TestChatHistoryAndMaterials(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	alice := insertUser(t, pool, "telegram", "chat-alice")
	bob := insertUser(t, pool, "vk", "chat-bob")
	own := insertMeeting(t, pool, alice, nil)
	insertJob(t, pool, own)
	insertTranscript(t, pool, own, "Обсудили миграцию в понедельник")
	foreign := insertMeeting(t, pool, bob, nil)
	insertJob(t, pool, foreign)
	insertTranscript(t, pool, foreign, "Чужая миграция")

	reads := postgres.NewMeetingReader(pool, time.Second)
	content, err := reads.ReadContent(ctx, alice, own)
	require.NoError(t, err)
	require.Equal(t, "Обсудили миграцию в понедельник", *content.Transcript)
	_, foreignErr := reads.ReadContent(ctx, alice, foreign)
	_, missingErr := reads.ReadContent(ctx, alice, 999999)
	require.ErrorIs(t, foreignErr, domain.ErrNotFound)
	require.ErrorIs(t, missingErr, domain.ErrNotFound, "чужая и отсутствующая встреча неразличимы")

	history := postgres.NewChatRepository(pool, time.Second)
	require.NoError(t, history.Save(ctx, usecase.ChatMessage{
		Owner: alice, Question: "Что решили по миграции?", Answer: "Перенесли на понедельник",
	}))
	require.NoError(t, history.Save(ctx, usecase.ChatMessage{
		Owner: alice, MeetingID: &own, Question: "Кто отвечает?", Answer: "Команда платформы",
	}))
	require.ErrorIs(t, history.Save(ctx, usecase.ChatMessage{
		Owner: alice, MeetingID: &foreign, Question: "чужой", Answer: "не сохраняется",
	}), domain.ErrNotFound)
	missing := int64(999999)
	require.ErrorIs(t, history.Save(ctx, usecase.ChatMessage{
		Owner: alice, MeetingID: &missing, Question: "отсутствующий", Answer: "не сохраняется",
	}), domain.ErrNotFound)

	rows, err := pool.Query(ctx,
		`SELECT meeting_id, question, answer FROM chat_messages WHERE user_id=$1 ORDER BY id`, alice)
	require.NoError(t, err)
	defer rows.Close()
	type saved struct {
		meetingID        *int64
		question, answer string
	}
	var got []saved
	for rows.Next() {
		var s saved
		require.NoError(t, rows.Scan(&s.meetingID, &s.question, &s.answer))
		got = append(got, s)
	}
	require.NoError(t, rows.Err())
	require.Len(t, got, 2, "вопросы по чужой и отсутствующей встрече не сохраняются")
	require.Nil(t, got[0].meetingID, "вопрос по архиву без связи со встречей")
	require.Equal(t, "Что решили по миграции?", got[0].question)
	require.Equal(t, "Перенесли на понедельник", got[0].answer)
	require.NotNil(t, got[1].meetingID)
	require.Equal(t, own, *got[1].meetingID, "вопрос по встрече хранит её ID")
	var foreignCount int
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM chat_messages WHERE user_id=$1`, bob).Scan(&foreignCount))
	require.Zero(t, foreignCount, "история принадлежит владельцу вопроса")
}
