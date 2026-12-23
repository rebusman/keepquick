package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// ResultRepository сохраняет результаты шагов и читает состояние встречи для следующего шага.
type ResultRepository struct {
	pool *pgxpool.Pool
}

// NewResultRepository собирает репозиторий результатов.
func NewResultRepository(pool *pgxpool.Pool) *ResultRepository {
	return &ResultRepository{pool: pool}
}

// SaveTranscript сохраняет транскрипцию upsert-ом; удалённая встреча → domain.ErrNotFound.
func (r *ResultRepository) SaveTranscript(ctx context.Context, id int64, t domain.Transcript) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx,
		`INSERT INTO transcripts (meeting_id, text, language, provider, model)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (meeting_id) DO UPDATE
		 SET text = EXCLUDED.text, language = EXCLUDED.language,
		     provider = EXCLUDED.provider, model = EXCLUDED.model`,
		id, t.Text, nullableString(t.Language), t.Provider, nullableString(t.Model))
	return mapResultErr(err, "save transcript")
}

type summaryDetails struct {
	KeyPoints   []string `json:"key_points"`
	Decisions   []string `json:"decisions"`
	ActionItems []string `json:"action_items"`
}

// SaveSummary сохраняет выжимку upsert-ом; удалённая встреча → domain.ErrNotFound.
func (r *ResultRepository) SaveSummary(ctx context.Context, id int64, s domain.Summary) error {
	details, err := json.Marshal(summaryDetails{
		KeyPoints: s.KeyPoints, Decisions: s.Decisions, ActionItems: s.ActionItems,
	})
	if err != nil {
		return fmt.Errorf("postgres: marshal summary details: %w", err)
	}
	_, err = querierFrom(ctx, r.pool).Exec(ctx,
		`INSERT INTO summaries (meeting_id, title, text, details, provider, model, prompt_version)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)
		 ON CONFLICT (meeting_id) DO UPDATE
		 SET title = EXCLUDED.title, text = EXCLUDED.text, details = EXCLUDED.details,
		     provider = EXCLUDED.provider, model = EXCLUDED.model, prompt_version = EXCLUDED.prompt_version`,
		id, nullableString(s.Title), s.Text, details, s.Provider,
		nullableString(s.Model), nullableString(s.PromptVersion))
	return mapResultErr(err, "save summary")
}

// LoadForStep читает владельца, файл и сохранённые результаты; отсутствие встречи → domain.ErrNotFound.
func (r *ResultRepository) LoadForStep(ctx context.Context, id int64) (usecase.StepInput, error) {
	var in usecase.StepInput
	var mime string
	var text, language, provider, model *string
	var summarySaved bool
	var sumTitle, sumText, sumProvider, sumModel, sumPrompt *string
	var sumDetails []byte
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT m.user_id, u.platform, u.external_id,
		        m.file_key, m.source_name, m.mime, m.size_bytes,
		        t.text, t.language, t.provider, t.model,
		        (s.meeting_id IS NOT NULL),
		        s.title, s.text, s.details, s.provider, s.model, s.prompt_version
		 FROM meetings m
		 JOIN users u ON u.id = m.user_id
		 LEFT JOIN transcripts t ON t.meeting_id = m.id
		 LEFT JOIN summaries s ON s.meeting_id = m.id
		 WHERE m.id = $1`, id).
		Scan(&in.Owner.ID, &in.Owner.Platform, &in.Owner.ExternalID,
			&in.Audio.Key, &in.Audio.SourceName, &mime, &in.Audio.Size,
			&text, &language, &provider, &model, &summarySaved,
			&sumTitle, &sumText, &sumDetails, &sumProvider, &sumModel, &sumPrompt)
	if errors.Is(err, pgx.ErrNoRows) {
		return usecase.StepInput{}, domain.ErrNotFound
	}
	if err != nil {
		return usecase.StepInput{}, fmt.Errorf("postgres: load step input: %w", err)
	}
	in.Audio.Format = formatForMIME(mime, in.Audio.SourceName)
	in.SummarySaved = summarySaved
	if text != nil {
		in.Transcript = &domain.Transcript{
			Text: *text, Language: deref(language), Provider: deref(provider), Model: deref(model),
		}
	}
	if summarySaved {
		s := domain.Summary{
			Title: deref(sumTitle), Text: deref(sumText), Provider: deref(sumProvider),
			Model: deref(sumModel), PromptVersion: deref(sumPrompt),
		}
		if len(sumDetails) > 0 {
			var d summaryDetails
			if err = json.Unmarshal(sumDetails, &d); err != nil {
				return usecase.StepInput{}, fmt.Errorf("postgres: unmarshal summary details: %w", err)
			}
			s.KeyPoints, s.Decisions, s.ActionItems = d.KeyPoints, d.Decisions, d.ActionItems
		}
		in.Summary = &s
	}
	return in, nil
}

func mapResultErr(err error, op string) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" {
		return domain.ErrNotFound
	}
	return fmt.Errorf("postgres: %s: %w", op, err)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func formatForMIME(mime, sourceName string) string {
	switch mime {
	case "audio/ogg", "audio/opus", "application/ogg":
		return "ogg"
	case "audio/mpeg", "audio/mp3":
		return "mp3"
	case "audio/mp4", "audio/m4a", "audio/x-m4a":
		return "m4a"
	case "audio/wav", "audio/x-wav", "audio/wave":
		return "wav"
	case "text/plain":
		return "txt"
	}
	return formatForExtension(sourceName)
}

func formatForExtension(sourceName string) string {
	switch strings.ToLower(filepath.Ext(sourceName)) {
	case ".ogg", ".opus":
		return "ogg"
	case ".mp3":
		return "mp3"
	case ".m4a":
		return "m4a"
	case ".wav":
		return "wav"
	case ".txt":
		return "txt"
	default:
		return ""
	}
}

var _ usecase.ResultRepository = (*ResultRepository)(nil)
