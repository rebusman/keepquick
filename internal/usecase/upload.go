package usecase

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"keepquick/internal/domain"
)

// UploadUseCase принимает запись: проверяет вход, сохраняет файл и атомарно создаёт встречу с задачей.
type UploadUseCase struct {
	logger   *slog.Logger
	policy   domain.UploadPolicy
	files    FileStore
	samples  SampleSource
	meetings MeetingRepository
	jobs     JobRepository
	tx       TxManager
	signal   JobSignal
}

// NewUploadUseCase собирает сценарий приёма записи.
func NewUploadUseCase(
	policy domain.UploadPolicy,
	files FileStore,
	samples SampleSource,
	meetings MeetingRepository,
	jobs JobRepository,
	tx TxManager,
	signal JobSignal,
	logger *slog.Logger,
) *UploadUseCase {
	return &UploadUseCase{
		logger:   logger,
		policy:   policy,
		files:    files,
		samples:  samples,
		meetings: meetings,
		jobs:     jobs,
		tx:       tx,
		signal:   signal,
	}
}

// UploadMeeting принимает поток и возвращает ID встречи со статусом created без ожидания распознавания.
func (uc *UploadUseCase) UploadMeeting(ctx context.Context, owner int64, in UploadInput) (UploadResult, error) {
	if prior, err := uc.priorDelivery(ctx, owner, in.SourceEventID); err != nil || prior.ID != 0 {
		return prior, err
	}
	return uc.upload(ctx, owner, in)
}

func (uc *UploadUseCase) priorDelivery(ctx context.Context, owner int64, eventID string) (UploadResult, error) {
	if eventID == "" {
		return UploadResult{}, nil
	}
	event, err := uc.meetings.FindEvent(ctx, owner, eventID)
	if errors.Is(err, domain.ErrNotFound) {
		return UploadResult{}, nil
	}
	if err != nil {
		return UploadResult{}, fmt.Errorf("check prior delivery: %w", err)
	}
	if event.Deleted {
		return UploadResult{ID: event.MeetingID}, domain.ErrEventDeleted
	}
	return UploadResult{ID: event.MeetingID, Status: event.Status}, nil
}

func (uc *UploadUseCase) upload(ctx context.Context, owner int64, in UploadInput) (UploadResult, error) {
	ctx = WithLogAttrs(ctx, slog.String("component", "upload"), slog.Int64("user_id", owner))
	stream, err := uc.validatedRecording(in)
	if err != nil {
		if uc.logger != nil {
			uc.logger.DebugContext(ctx, "recording rejected", "declared_size", in.DeclaredSize)
		}
		return UploadResult{}, err
	}
	key, err := newFileKey()
	if err != nil {
		return UploadResult{}, fmt.Errorf("generate file key: %w", err)
	}
	counter := &countingReader{r: stream}
	if err = uc.files.Save(ctx, key, counter); err != nil {
		return UploadResult{}, errors.Join(fmt.Errorf("save recording: %w", err), uc.removeRecording(ctx, key))
	}
	if counter.n > uc.policy.MaxSizeBytes() {
		sizeErr := fmt.Errorf("%w: limit %d bytes", domain.ErrFileTooLarge, uc.policy.MaxSizeBytes())
		return UploadResult{}, errors.Join(sizeErr, uc.removeRecording(ctx, key))
	}
	if uc.logger != nil {
		uc.logger.InfoContext(ctx, "file received")
	}
	meeting := domain.Meeting{
		UserID:        owner,
		FileKey:       key,
		SourceName:    in.SourceName,
		MIME:          mimeForFormat(in.Format),
		SizeBytes:     counter.n,
		SourceEventID: in.SourceEventID,
	}
	return uc.createMeeting(ctx, meeting)
}

func (uc *UploadUseCase) createMeeting(ctx context.Context, meeting domain.Meeting) (UploadResult, error) {
	owner := meeting.UserID
	var created domain.Meeting
	var createdJob domain.Job
	txErr := uc.tx.WithinTx(ctx, func(ctx context.Context) error {
		m, createErr := uc.meetings.Create(ctx, owner, meeting)
		if createErr != nil {
			return fmt.Errorf("create meeting: %w", createErr)
		}
		created = m
		job, jobErr := uc.jobs.Create(ctx, owner, m.ID)
		if jobErr != nil {
			return fmt.Errorf("create job: %w", jobErr)
		}
		createdJob = job
		return nil
	})
	if txErr != nil {
		if uc.logger != nil {
			uc.logger.ErrorContext(ctx, "upload transaction failed", "error_code", "database_failed")
		}
		return uc.resolveTxFailure(ctx, owner, meeting.FileKey, meeting.SourceEventID, created, txErr)
	}
	if uc.logger != nil {
		uc.logger.InfoContext(
			ctx,
			"job created",
			"meeting_id",
			created.ID,
			"job_id",
			createdJob.ID,
			"status",
			domain.StatusCreated,
		)
	}
	uc.signal.Wake()
	return UploadResult{ID: created.ID, Status: domain.StatusCreated}, nil
}

// UploadSample открывает образец из каталога тестовых данных и принимает его по тем же правилам.
func (uc *UploadUseCase) UploadSample(ctx context.Context, owner int64, name, eventID string) (UploadResult, error) {
	if prior, err := uc.priorDelivery(ctx, owner, eventID); err != nil || prior.ID != 0 {
		return prior, err
	}
	rc, err := uc.samples.Open(ctx, name)
	if err != nil {
		return UploadResult{}, fmt.Errorf("open sample: %w", err)
	}
	defer rc.Close()
	format := strings.TrimPrefix(filepath.Ext(name), ".")
	return uc.upload(ctx, owner, UploadInput{
		SourceName:    filepath.Base(name),
		SourceEventID: eventID,
		Format:        format,
		MIME:          mimeForFormat(format),
		Content:       rc,
	})
}

// resolveTxFailure различает дубль, подтверждённый откат и неопределённый исход коммита.
func (uc *UploadUseCase) resolveTxFailure(
	ctx context.Context,
	owner int64,
	key string,
	eventID string,
	created domain.Meeting,
	txErr error,
) (UploadResult, error) {
	if _, ok := errors.AsType[*domain.DuplicateEventError](txErr); ok {
		cleanupErr := uc.removeRecording(ctx, key)
		prior, err := uc.priorDelivery(ctx, owner, eventID)
		if err == nil && prior.ID == 0 {
			err = fmt.Errorf("duplicate delivery missing: %w", domain.ErrNotFound)
		}
		return prior, errors.Join(err, cleanupErr)
	}
	if errors.Is(txErr, ErrCommitUncertain) {
		exists, err := uc.meetings.Exists(ctx, owner, created.ID)
		if err != nil {
			return UploadResult{}, fmt.Errorf("commit outcome unknown: %w", txErr)
		}
		if exists {
			uc.signal.Wake()
			return UploadResult{ID: created.ID, Status: domain.StatusCreated}, nil
		}
		return UploadResult{}, txErr
	}
	return UploadResult{}, errors.Join(txErr, uc.removeRecording(ctx, key))
}

func (uc *UploadUseCase) removeRecording(ctx context.Context, key string) error {
	const cleanupTimeout = 5 * time.Second
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := uc.files.Delete(ctx, key); err != nil {
		return fmt.Errorf("remove uncommitted recording: %w", err)
	}
	return nil
}

func newFileKey() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("read random: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

func mimeForFormat(format string) string {
	switch format {
	case "ogg":
		return "audio/ogg"
	case "mp3":
		return "audio/mpeg"
	case "m4a":
		return "audio/mp4"
	case "wav":
		return "audio/wav"
	case "txt":
		return "text/plain"
	default:
		return "application/octet-stream"
	}
}

type countingReader struct {
	r io.Reader
	n int64
}

// Read читает поток и учитывает прочитанные байты.
func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err //nolint:wrapcheck // io.Reader обязан возвращать исходную ошибку (io.EOF) без оборачивания.
}

func (uc *UploadUseCase) validatedRecording(in UploadInput) (io.Reader, error) {
	if err := uc.policy.Validate(in.Format, in.DeclaredSize); err != nil {
		return nil, fmt.Errorf("validate upload: %w", err)
	}
	head, err := io.ReadAll(io.LimitReader(in.Content, domain.ContentHeadBytes))
	if err != nil {
		return nil, fmt.Errorf("read recording head: %w", err)
	}
	if err = domain.ValidateContent(in.Format, head); err != nil {
		return nil, fmt.Errorf("validate recording content: %w", err)
	}

	return io.LimitReader(io.MultiReader(bytes.NewReader(head), in.Content), uc.policy.MaxSizeBytes()+1), nil
}
