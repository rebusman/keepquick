//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/usecase"
)

func searchFixture(t *testing.T) (*pgxpool.Pool, *postgres.MeetingReader, int64, int64) {
	t.Helper()
	pool := startMigratedPool(t)
	alice := insertUser(t, pool, "telegram", "search-alice")
	bob := insertUser(t, pool, "vk", "search-bob")
	return pool, postgres.NewMeetingReader(pool, 5*time.Second), alice, bob
}

func searchMeeting(t *testing.T, pool *pgxpool.Pool, owner int64, transcript, summary string) int64 {
	t.Helper()
	id := insertMeeting(t, pool, owner, nil)
	insertJob(t, pool, id)
	if transcript != "" {
		insertTranscript(t, pool, id, transcript)
	}
	if summary != "" {
		insertSummary(t, pool, id, summary)
	}
	return id
}

func hitByID(hits []usecase.SearchHit, id int64) (usecase.SearchHit, bool) {
	for _, hit := range hits {
		if hit.ID == id {
			return hit, true
		}
	}
	return usecase.SearchHit{}, false
}

func positionOf(t *testing.T, hits []usecase.SearchHit, id int64) int {
	t.Helper()
	for i, hit := range hits {
		if hit.ID == id {
			return i
		}
	}
	t.Fatalf("meeting %d not found in hits %+v", id, hits)
	return -1
}

func TestSearchMorphologyAndSnippetSource(t *testing.T) {
	pool, reads, alice, _ := searchFixture(t)
	ctx := t.Context()
	transcriptOnly := searchMeeting(t, pool, alice, "К релизу готовим отчёт и план выката", "Отчёт готов не полностью")
	summaryOnly := searchMeeting(t, pool, alice, "", "Обсудили ротацию сертификатов доступа")

	hits, err := reads.Search(ctx, alice, usecase.SearchQuery{Query: "релиз", Limit: 10})
	require.NoError(t, err)
	hit, ok := hitByID(hits, transcriptOnly)
	require.True(t, ok, "морфология: релиз должен найти релизу")
	require.Contains(t, hit.Snippet, usecase.MarkStart+"релизу"+usecase.MarkStop)
	require.Contains(t, hit.Snippet, "план выката", "фрагмент берётся из транскрипции, а не из выжимки")
	require.NotContains(t, hit.Snippet, "Отчёт готов не полностью")

	hits, err = reads.Search(ctx, alice, usecase.SearchQuery{Query: "ротация", Limit: 10})
	require.NoError(t, err)
	hit, ok = hitByID(hits, summaryOnly)
	require.True(t, ok, "совпадение только в выжимке")
	require.Contains(t, hit.Snippet, usecase.MarkStart+"ротацию"+usecase.MarkStop)
}

func TestSearchQuotedPhrase(t *testing.T) {
	pool, reads, alice, _ := searchFixture(t)
	ctx := t.Context()
	searchMeeting(t, pool, alice, "", "Антиротация ключей")
	hits, err := reads.Search(ctx, alice, usecase.SearchQuery{Query: `"ротация ключей"`, Limit: 10})
	require.NoError(t, err)
	require.Empty(t, hits, "часть фразы внутри другого слова не образует совпадения")

	phrase := searchMeeting(t, pool, alice, "ротация ключей прошла успешно", "")
	scattered := searchMeeting(t, pool, alice, "ключи для ротации хранилища", "")
	hits, err = reads.Search(ctx, alice, usecase.SearchQuery{Query: `"ротация ключей"`, Limit: 10})
	require.NoError(t, err)
	require.Len(t, hits, 1, "фраза целиком даёт единственный результат")
	require.Equal(t, phrase, hits[0].ID)
	_, ok := hitByID(hits, scattered)
	require.False(t, ok, "разрозненные слова не считаются совпадением фразы")
}

type capturedChatMaterials struct {
	docs []usecase.ContextDoc
}

func (c *capturedChatMaterials) Answer(_ context.Context, _ string, docs []usecase.ContextDoc) (string, error) {
	c.docs = docs
	return "Ответ", nil
}

func TestChatRelevantTranscript(t *testing.T) {
	pool, reads, alice, _ := searchFixture(t)
	const fact = "Миграцию ведёт Мария"
	for _, tc := range []struct {
		name       string
		transcript string
		summary    string
		scoped     bool
	}{
		{"scoped late match", strings.Repeat("Обсуждение. ", 800) + fact, "План работ", true},
		{"archive summary match", fact, "Релиз согласован", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := searchMeeting(t, pool, alice, tc.transcript, tc.summary)
			var scope int64
			question := "Релиз"
			if tc.scoped {
				scope, question = id, "Кто ведёт миграцию?"
			}
			llm := &capturedChatMaterials{}
			chat := usecase.NewChatUseCase(reads, reads, llm, postgres.NewChatRepository(pool, time.Second),
				12000, time.Second)
			answer, err := chat.AskQuestion(t.Context(), alice, scope, question)
			require.NoError(t, err)
			require.Equal(t, []int64{id}, answer.Sources)
			require.Len(t, llm.docs, 2)
			require.Contains(t, llm.docs[0].Text, tc.summary)
			require.Contains(t, llm.docs[1].Text, fact)
			require.NotContains(t, llm.docs[1].Text, tc.summary)
		})
	}
}

func TestSearchRanking(t *testing.T) {
	pool, reads, alice, _ := searchFixture(t)
	ctx := t.Context()
	rankHigh := searchMeeting(t, pool, alice, "релиз релиз релиз", "")
	rankLow := searchMeeting(t, pool, alice, "релиз", "")
	tieOlder := searchMeeting(t, pool, alice, "релиз", "")
	tieNewer := searchMeeting(t, pool, alice, "релиз", "")
	for _, m := range []struct {
		id   int64
		date string
	}{{rankHigh, "2026-01-01"}, {rankLow, "2026-06-01"}, {tieOlder, "2026-02-01"}, {tieNewer, "2026-03-01"}} {
		_, err := pool.Exec(ctx, `UPDATE meetings SET created_at=$2 WHERE id=$1`, m.id, m.date)
		require.NoError(t, err)
	}

	hits, err := reads.Search(ctx, alice, usecase.SearchQuery{Query: "релиз", Limit: 10})
	require.NoError(t, err)
	require.Less(t, positionOf(t, hits, rankHigh), positionOf(t, hits, rankLow),
		"релевантность важнее даты")
	require.Less(t, positionOf(t, hits, tieNewer), positionOf(t, hits, tieOlder),
		"при равной релевантности новые встречи раньше")
}

func TestSearchOwnerIsolationAndEmpty(t *testing.T) {
	pool, reads, alice, bob := searchFixture(t)
	ctx := t.Context()
	own := searchMeeting(t, pool, alice, "релиз своей встречи", "")
	foreign := searchMeeting(t, pool, bob, "релиз чужой встречи и бобслей", "")

	hits, err := reads.Search(ctx, alice, usecase.SearchQuery{Query: "релиз", Limit: 10})
	require.NoError(t, err)
	_, ok := hitByID(hits, own)
	require.True(t, ok)
	_, ok = hitByID(hits, foreign)
	require.False(t, ok, "чужая встреча не возвращается")

	hits, err = reads.Search(ctx, bob, usecase.SearchQuery{Query: "релиз", Limit: 10})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	require.Equal(t, foreign, hits[0].ID)

	for _, query := range []string{"абракадабра", "бобслей"} {
		hits, err = reads.Search(ctx, alice, usecase.SearchQuery{Query: query, Limit: 10})
		require.NoError(t, err)
		require.Empty(t, hits, "пустая выдача для %q", query)
	}
	hits, err = reads.Search(ctx, alice, usecase.SearchQuery{Query: "релиз", Limit: 1})
	require.NoError(t, err)
	require.Len(t, hits, 1, "лимит выдачи из запроса")
}

// запасная ветка идентификатора.
func TestSearchIdentifierFallback(t *testing.T) {
	pool, reads, alice, _ := searchFixture(t)
	ctx := t.Context()
	ident := searchMeeting(t, pool, alice, "", "Обсудили инцидент INC-4217 и план выката")
	var ftsMatches bool
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT s.tsv @@ websearch_to_tsquery('russian', 'C-4217') FROM summaries s WHERE s.meeting_id=$1`,
		ident).Scan(&ftsMatches))
	require.False(t, ftsMatches, "полнотекстовый запрос не должен находить часть идентификатора")

	hits, err := reads.Search(ctx, alice, usecase.SearchQuery{Query: "C-4217", Limit: 10})
	require.NoError(t, err)
	hit, ok := hitByID(hits, ident)
	require.True(t, ok, "запасная ветка находит буквальное совпадение")
	require.Contains(t, hit.Snippet, usecase.MarkStart+"C-4217"+usecase.MarkStop)

	underscore := searchMeeting(t, pool, alice, "", "Обсудили vm_agent и его настройку")
	searchMeeting(t, pool, alice, "", "Обсудили vmXagent и его настройку")
	hits, err = reads.Search(ctx, alice, usecase.SearchQuery{Query: "m_agent", Limit: 10})
	require.NoError(t, err)
	require.Len(t, hits, 1, "метасимволы LIKE экранируются: '_' не заменяет любой символ")
	require.Equal(t, underscore, hits[0].ID)

	// идентификатор только в транскрипции: запасная ветка ищет и транскрипции.
	for _, tc := range []struct {
		query, transcript, summary string
	}{
		{"C-777", "Заметили инцидент INC-777 в логах", "Обсудили планы"},
		{"C-888", "Видели INC-888 в отчёте", ""},
	} {
		meeting := searchMeeting(t, pool, alice, tc.transcript, tc.summary)
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT t.tsv @@ websearch_to_tsquery('russian', $2) FROM transcripts t WHERE t.meeting_id=$1`,
			meeting, tc.query).Scan(&ftsMatches))
		require.False(t, ftsMatches, "полнотекстовый запрос %q не должен находить часть идентификатора", tc.query)
		hits, err = reads.Search(ctx, alice, usecase.SearchQuery{Query: tc.query, Limit: 10})
		require.NoError(t, err)
		require.Len(t, hits, 1, "запасная ветка находит %q в транскрипции", tc.query)
		require.Equal(t, meeting, hits[0].ID)
		require.Contains(t, hits[0].Snippet, usecase.MarkStart+tc.query+usecase.MarkStop)
	}
}

// замер find на 1000 встречах владельца при 10000 встречах всего.
func TestSearchPerformance(t *testing.T) {
	pool, reads, alice, bob := searchFixture(t)
	ctx := t.Context()
	_, err := pool.Exec(ctx, `INSERT INTO meetings (user_id, file_key, mime, size_bytes)
		SELECT $1, 'bulk-a-'||g, 'audio/ogg', 0 FROM generate_series(1,1000) g`, alice)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO meetings (user_id, file_key, mime, size_bytes)
		SELECT $1, 'bulk-b-'||g, 'audio/ogg', 0 FROM generate_series(1,9000) g`, bob)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO jobs (meeting_id) SELECT id FROM meetings`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO transcripts (meeting_id, text, provider)
		SELECT id, 'Обсудили релиз и план выката встречи номер '||id, 'mock' FROM meetings`)
	require.NoError(t, err)

	start := time.Now()
	hits, err := reads.Search(ctx, alice, usecase.SearchQuery{Query: "релиз", Limit: 10})
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Len(t, hits, 10)
	require.Less(t, elapsed, time.Second, "find отвечает не позже 1 с")
	t.Logf("find: %v, 1000 встреч владельца, 10000 встреч всего, postgres:16-alpine в testcontainers", elapsed)

	rows, err := pool.Query(ctx, `EXPLAIN (ANALYZE, BUFFERS)
		SELECT m.id, m.created_at, j.status,
		       ts_headline('russian',
		         CASE WHEN t.tsv @@ query THEN t.text ELSE coalesce(s.title, '') || ' ' || s.text END,
		         query, 'MaxFragments=2, MaxWords=25, MinWords=8') AS snippet
		FROM meetings m
		JOIN jobs j ON j.meeting_id = m.id
		LEFT JOIN transcripts t ON t.meeting_id = m.id
		LEFT JOIN summaries s ON s.meeting_id = m.id,
		     websearch_to_tsquery('russian', 'релиз') query
		WHERE m.user_id = $1 AND (t.tsv @@ query OR s.tsv @@ query)
		ORDER BY ts_rank(coalesce(t.tsv, ''::tsvector) || coalesce(s.tsv, ''::tsvector), query) DESC,
		         m.created_at DESC, m.id DESC
		LIMIT 10`, alice)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		t.Logf("EXPLAIN: %s", line)
	}
	require.NoError(t, rows.Err())
}

func TestChatShortKeyword(t *testing.T) {
	pool, reads, owner, _ := searchFixture(t)
	id := searchMeeting(t, pool, owner, "Переход на Go запланирован на пятницу", "")
	llm := &capturedChatMaterials{}
	chat := usecase.NewChatUseCase(reads, reads, llm, postgres.NewChatRepository(pool, time.Second),
		12000, time.Second)
	answer, err := chat.AskQuestion(t.Context(), owner, 0, "Когда обновим Go?")
	require.NoError(t, err)
	require.Equal(t, []int64{id}, answer.Sources)
	require.NotEmpty(t, llm.docs)
}

func TestSearchEmptyKeywordsKeepsFindBehavior(t *testing.T) {
	pool, reads, alice, _ := searchFixture(t)
	id := searchMeeting(t, pool, alice, "", "Релиз запланирован на пятницу")

	for name, keywords := range map[string][]string{"nil": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			hits, err := reads.Search(t.Context(), alice, usecase.SearchQuery{
				Query: "ятниц", Keywords: keywords, Limit: 10,
			})
			require.NoError(t, err)
			hit, ok := hitByID(hits, id)
			require.True(t, ok, "без Keywords запрос идёт по прежним правилам find, включая буквальное совпадение")
			require.Contains(t, hit.Snippet, usecase.MarkStart+"ятниц"+usecase.MarkStop)

			hits, err = reads.Search(t.Context(), alice, usecase.SearchQuery{
				Query: "релиз пятницу", Keywords: keywords, Limit: 10,
			})
			require.NoError(t, err)
			_, ok = hitByID(hits, id)
			require.True(t, ok)

			hits, err = reads.Search(t.Context(), alice, usecase.SearchQuery{
				Query: "релиз отпуск", Keywords: keywords, Limit: 10,
			})
			require.NoError(t, err)
			require.Empty(t, hits, "find сохраняет семантику «И»")
		})
	}
}

func TestSearchKeywordsAny(t *testing.T) {
	pool, reads, alice, _ := searchFixture(t)
	ctx := t.Context()
	id := searchMeeting(t, pool, alice, "Релиз запланирован на пятницу", "")

	hits, err := reads.Search(ctx, alice, usecase.SearchQuery{
		Query: "Когда состоится релиз?", Keywords: []string{"состоится", "релиз"}, Limit: 10,
	})
	require.NoError(t, err)
	_, ok := hitByID(hits, id)
	require.True(t, ok, "любое из слов должно находить встречу")

	hits, err = reads.Search(ctx, alice, usecase.SearchQuery{Query: "Когда состоится релиз?", Limit: 10})
	require.NoError(t, err)
	_, ok = hitByID(hits, id)
	require.False(t, ok, "find сохраняет семантику «И»")
}
