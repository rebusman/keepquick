package postgres

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"keepquick/internal/usecase"
)

const (
	searchHeadlinePrefix = "MaxFragments=2, MaxWords=25, MinWords=8, StartSel="
	literalWindowRunes   = 40
)

// Search ищет встречи владельца по транскрипциям и выжимкам.
func (r *MeetingReader) Search(
	ctx context.Context,
	owner int64,
	q usecase.SearchQuery,
) ([]usecase.SearchHit, error) {
	if len(q.Keywords) > 0 {
		keywordCtx, cancel := context.WithTimeout(ctx, r.timeout)
		defer cancel()
		q.Query = strings.Join(q.Keywords, " or ")
		return r.searchFullText(keywordCtx, owner, q)
	}
	if strings.TrimSpace(q.Query) == "" {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	hits, err := r.searchFullText(ctx, owner, q)
	if err != nil || len(hits) > 0 || strings.Contains(q.Query, `"`) {
		return hits, err
	}
	return r.searchLiteral(ctx, owner, q)
}

func (r *MeetingReader) searchFullText(
	ctx context.Context,
	owner int64,
	q usecase.SearchQuery,
) ([]usecase.SearchHit, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT m.id, m.created_at, j.status,
		       ts_headline('russian',
		         CASE WHEN t.tsv @@ query THEN t.text ELSE coalesce(s.title, '') || ' ' || s.text END,
		         query, $4 || ', StopSel=' || $5) AS snippet
		FROM meetings m
		JOIN jobs j ON j.meeting_id = m.id
		LEFT JOIN transcripts t ON t.meeting_id = m.id
		LEFT JOIN summaries s ON s.meeting_id = m.id,
		     websearch_to_tsquery('russian', $2) query
		WHERE m.user_id = $1 AND (t.tsv @@ query OR s.tsv @@ query)
		ORDER BY ts_rank(coalesce(t.tsv, ''::tsvector) || coalesce(s.tsv, ''::tsvector), query) DESC,
		         m.created_at DESC, m.id DESC
		LIMIT $3`,
		owner, q.Query, q.Limit, searchHeadlinePrefix+usecase.MarkStart, usecase.MarkStop)
	if err != nil {
		return nil, fmt.Errorf("postgres: search meetings: %w", err)
	}
	hits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (usecase.SearchHit, error) {
		var hit usecase.SearchHit
		if scanErr := row.Scan(&hit.ID, &hit.CreatedAt, &hit.Status, &hit.Snippet); scanErr != nil {
			return usecase.SearchHit{}, fmt.Errorf("scan search hit: %w", scanErr)
		}
		return hit, nil
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: read search hits: %w", err)
	}
	return hits, nil
}

func (r *MeetingReader) searchLiteral(
	ctx context.Context,
	owner int64,
	q usecase.SearchQuery,
) ([]usecase.SearchHit, error) {
	needle := strings.TrimSpace(q.Query)
	if needle == "" {
		return nil, nil
	}
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT m.id, m.created_at, j.status,
		       coalesce(s.title, '') || ' ' || coalesce(s.text, '') || ' ' || coalesce(t.text, '')
		FROM meetings m
		JOIN jobs j ON j.meeting_id = m.id
		LEFT JOIN summaries s ON s.meeting_id = m.id
		LEFT JOIN transcripts t ON t.meeting_id = m.id
		WHERE m.user_id = $1
		  AND (s.title ILIKE '%' || $2 || '%' ESCAPE '\'
		    OR s.text ILIKE '%' || $2 || '%' ESCAPE '\'
		    OR t.text ILIKE '%' || $2 || '%' ESCAPE '\')
		ORDER BY m.created_at DESC, m.id DESC
		LIMIT $3`, owner, escapeLike(needle), q.Limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: literal search: %w", err)
	}
	hits, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (usecase.SearchHit, error) {
		var hit usecase.SearchHit
		var text string
		if scanErr := row.Scan(&hit.ID, &hit.CreatedAt, &hit.Status, &text); scanErr != nil {
			return usecase.SearchHit{}, fmt.Errorf("scan literal hit: %w", scanErr)
		}
		hit.Snippet = literalSnippet(text, needle)
		return hit, nil
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: read literal hits: %w", err)
	}
	return hits, nil
}

// escapeLike экранирует метасимволы LIKE, чтобы строка искалась буквально.
func escapeLike(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '\\', '%', '_':
			b.WriteRune('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// literalSnippet выделяет буквальное совпадение нейтральными маркерами в окне вокруг него.
func literalSnippet(text, needle string) string {
	loc := regexp.MustCompile(`(?i)` + regexp.QuoteMeta(needle)).FindStringIndex(text)
	if loc == nil {
		return text
	}
	start, end := loc[0], loc[1]
	for range literalWindowRunes {
		if start == 0 {
			break
		}
		_, size := utf8.DecodeLastRuneInString(text[:start])
		start -= size
	}
	for range literalWindowRunes {
		if end == len(text) {
			break
		}
		_, size := utf8.DecodeRuneInString(text[end:])
		end += size
	}
	var b strings.Builder
	if start > 0 {
		b.WriteString("…")
	}
	b.WriteString(text[start:loc[0]])
	b.WriteString(usecase.MarkStart)
	b.WriteString(text[loc[0]:loc[1]])
	b.WriteString(usecase.MarkStop)
	b.WriteString(text[loc[1]:end])
	if end < len(text) {
		b.WriteString("…")
	}
	return b.String()
}

var _ usecase.MeetingSearch = (*MeetingReader)(nil)
