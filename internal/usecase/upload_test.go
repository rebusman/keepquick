//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете, внешний тест импортировал бы usecase.
package usecase

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type fakeFileStore struct {
	saved     map[string][]byte
	deleted   []string
	saveErr   error
	deleteErr error
	afterSave func()
}

func (f *fakeFileStore) Save(_ context.Context, key string, stream io.Reader) error {
	if f.saveErr != nil {
		return f.saveErr
	}
	data, err := io.ReadAll(stream)
	if err != nil {
		return err
	}
	if f.saved == nil {
		f.saved = map[string][]byte{}
	}
	f.saved[key] = data
	if f.afterSave != nil {
		f.afterSave()
	}
	return nil
}

func (f *fakeFileStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("unbounded cleanup")
	}
	if f.deleteErr != nil {
		return f.deleteErr
	}
	f.deleted = append(f.deleted, key)
	delete(f.saved, key)
	return nil
}

type fakeMeetingRepo struct {
	created     []domain.Meeting
	nextID      int64
	createErr   error
	dupID       int64
	lookupErr   error
	conflicted  bool
	exists      bool
	existsErr   error
	deleteOwner int64
	deleteID    int64
	deleteErr   error
	event       *ProcessedEvent
}

func (f *fakeMeetingRepo) FindEvent(_ context.Context, owner int64, eventID string) (ProcessedEvent, error) {
	if f.conflicted {
		if f.lookupErr != nil {
			return ProcessedEvent{}, f.lookupErr
		}
		return ProcessedEvent{MeetingID: f.dupID, Status: domain.StatusCompleted}, nil
	}
	if f.event != nil {
		return *f.event, nil
	}
	for _, m := range f.created {
		if m.UserID == owner && m.SourceEventID == eventID {
			return ProcessedEvent{MeetingID: m.ID, Status: domain.StatusCreated}, nil
		}
	}
	return ProcessedEvent{}, domain.ErrNotFound
}

func (f *fakeMeetingRepo) Create(_ context.Context, owner int64, m domain.Meeting) (domain.Meeting, error) {
	if f.dupID > 0 {
		f.conflicted = true
		return domain.Meeting{}, &domain.DuplicateEventError{MeetingID: f.dupID}
	}
	if f.createErr != nil {
		return domain.Meeting{}, f.createErr
	}
	f.nextID++
	m.ID = f.nextID
	m.UserID = owner
	f.created = append(f.created, m)
	return m, nil
}

func (f *fakeMeetingRepo) Exists(_ context.Context, _ int64, _ int64) (bool, error) {
	return f.exists, f.existsErr
}

func (f *fakeMeetingRepo) Delete(_ context.Context, owner int64, id int64) error {
	f.deleteOwner, f.deleteID = owner, id
	return f.deleteErr
}

type fakeJobRepo struct {
	created       []int64
	createErr     error
	requeueOwner  int64
	requeueID     int64
	requeueStatus domain.JobStatus
	requeueErr    error
}

func (f *fakeJobRepo) Create(_ context.Context, _ int64, meetingID int64) (domain.Job, error) {
	if f.createErr != nil {
		return domain.Job{}, f.createErr
	}
	f.created = append(f.created, meetingID)
	return domain.Job{ID: int64(len(f.created)), MeetingID: meetingID, Status: domain.StatusCreated}, nil
}

func (f *fakeJobRepo) Claim(_ context.Context, _ int, _ time.Duration) ([]domain.Job, error) {
	return nil, nil
}

func (f *fakeJobRepo) Extend(_ context.Context, _ int64, _ int64, _ time.Duration) error {
	return nil
}

func (f *fakeJobRepo) Transition(_ context.Context, _ int64, _ int64, _, _ domain.JobStatus, _ TransitionOpts) error {
	return nil
}

func (f *fakeJobRepo) Requeue(_ context.Context, owner int64, id int64) (domain.JobStatus, error) {
	f.requeueOwner, f.requeueID = owner, id
	return f.requeueStatus, f.requeueErr
}

func (f *fakeJobRepo) ReleaseExpired(_ context.Context, _ domain.RecoveryPolicy) (Released, error) {
	return Released{}, nil
}

type fakeTxManager struct {
	commitErr error
	ran       bool
}

func (f *fakeTxManager) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	f.ran = true
	if err := fn(ctx); err != nil {
		return err
	}
	return f.commitErr
}

type fakeJobSignal struct{ wakes int }

func (f *fakeJobSignal) Wake() { f.wakes++ }

type fakeSampleSource struct {
	data string
	err  error
}

func (f *fakeSampleSource) Open(_ context.Context, _ string) (io.ReadCloser, error) {
	if f.err != nil {
		return nil, f.err
	}
	return io.NopCloser(strings.NewReader(f.data)), nil
}

type uploadFixture struct {
	files    *fakeFileStore
	meetings *fakeMeetingRepo
	jobs     *fakeJobRepo
	tx       *fakeTxManager
	signal   *fakeJobSignal
	samples  *fakeSampleSource
	uc       *UploadUseCase
}

func newUploadFixture(maxSize int64) *uploadFixture {
	f := &uploadFixture{
		files:    &fakeFileStore{},
		meetings: &fakeMeetingRepo{},
		jobs:     &fakeJobRepo{},
		tx:       &fakeTxManager{},
		signal:   &fakeJobSignal{},
		samples:  &fakeSampleSource{},
	}
	policy := domain.NewUploadPolicy([]string{"ogg", "mp3", "txt"}, maxSize)
	f.uc = NewUploadUseCase(policy, f.files, f.samples, f.meetings, f.jobs, f.tx, f.signal, nil)
	return f
}

func TestUploadMeetingSuccess(t *testing.T) {
	f := newUploadFixture(1024)
	ctx := context.Background()
	res, err := f.uc.UploadMeeting(ctx, 7, UploadInput{
		SourceName: "meeting.ogg", Format: "ogg", MIME: "audio/ogg", Content: strings.NewReader("OggS audio data"),
	})
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if res.ID == 0 || res.Status != domain.StatusCreated {
		t.Fatalf("result = %+v, want ID and created", res)
	}
	if f.signal.wakes != 1 {
		t.Fatalf("wakes = %d, want exactly 1 after commit", f.signal.wakes)
	}
	if !f.tx.ran || len(f.meetings.created) != 1 || len(f.jobs.created) != 1 {
		t.Fatal("expected one meeting and one job created in tx")
	}
	if len(f.files.saved) != 1 {
		t.Fatalf("expected one saved file, have %d", len(f.files.saved))
	}
	m := f.meetings.created[0]
	if m.SizeBytes != int64(len("OggS audio data")) {
		t.Fatalf("SizeBytes = %d, want actual byte count", m.SizeBytes)
	}
	if m.FileKey == "meeting.ogg" || m.SourceName != "meeting.ogg" {
		t.Fatalf("key must be system-generated and independent of source name: %+v", m)
	}
	if _, ok := f.files.saved[m.FileKey]; !ok {
		t.Fatal("meeting must reference the saved file key")
	}
}

func TestUploadMeetingValidation(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		in      UploadInput
		wantErr error
	}{
		{
			"unsupported format",
			UploadInput{Format: "avi", Content: strings.NewReader("OggS data")},
			domain.ErrUnsupportedFormat,
		},
		{
			"declared over limit",
			UploadInput{Format: "ogg", DeclaredSize: 11, Content: strings.NewReader("OggS data")},
			domain.ErrFileTooLarge,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newUploadFixture(10)
			_, err := f.uc.UploadMeeting(ctx, 7, tc.in)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if len(f.files.saved) != 0 || len(f.meetings.created) != 0 || f.signal.wakes != 0 {
				t.Fatal("validation failure must not save file or create meeting")
			}
		})
	}
}

func TestUploadMeetingActualSize(t *testing.T) {
	ctx := context.Background()

	atLimit := newUploadFixture(10)
	if _, err := atLimit.uc.UploadMeeting(
		ctx,
		7,
		UploadInput{Format: "ogg", Content: strings.NewReader("OggS12345")},
	); err != nil {
		t.Fatalf("size at limit must be accepted: %v", err)
	}

	over := newUploadFixture(10)
	_, err := over.uc.UploadMeeting(ctx, 7, UploadInput{Format: "ogg", Content: strings.NewReader("OggS1234567")})
	if !errors.Is(err, domain.ErrFileTooLarge) {
		t.Fatalf("err = %v, want ErrFileTooLarge", err)
	}
	if len(over.files.saved) != 0 || len(over.files.deleted) != 1 || len(over.meetings.created) != 0 {
		t.Fatal("oversize must delete partial file and create no meeting")
	}
}

func TestUploadMeetingSaveError(t *testing.T) {
	f := newUploadFixture(1024)
	f.files.saveErr = errors.New("disk full")
	_, err := f.uc.UploadMeeting(
		context.Background(),
		7,
		UploadInput{Format: "ogg", Content: strings.NewReader("OggS data")},
	)
	if err == nil {
		t.Fatal("expected save error")
	}
	if len(f.files.deleted) != 1 || len(f.meetings.created) != 0 || f.signal.wakes != 0 {
		t.Fatal("save error must compensate file and create nothing")
	}
}

func TestUploadMeetingRollback(t *testing.T) {
	f := newUploadFixture(1024)
	f.jobs.createErr = errors.New("job insert failed")
	_, err := f.uc.UploadMeeting(
		context.Background(),
		7,
		UploadInput{Format: "ogg", Content: strings.NewReader("OggS data")},
	)
	if err == nil {
		t.Fatal("expected job creation error")
	}
	if len(f.files.deleted) != 1 || f.signal.wakes != 0 {
		t.Fatal("confirmed rollback must delete file and not wake queue")
	}
}

func TestCancelledUploadCleanup(t *testing.T) {
	for _, deleteErr := range []error{nil, errors.New("disk unavailable")} {
		f := newUploadFixture(1024)
		f.files.deleteErr = deleteErr
		f.jobs.createErr = context.Canceled
		ctx, cancel := context.WithCancel(t.Context())
		f.files.afterSave = cancel
		_, err := f.uc.UploadMeeting(ctx, 7, UploadInput{Format: "ogg", Content: strings.NewReader("OggS data")})
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lost cancellation: %v", err)
		}
		if deleteErr != nil && !errors.Is(err, deleteErr) {
			t.Fatalf("lost cleanup failure: %v", err)
		}
		if deleteErr == nil && len(f.files.saved) != 0 {
			t.Fatal("cancelled upload left recording")
		}
	}
}

func TestRedeliveryReturnsCurrentStatus(t *testing.T) {
	f := newUploadFixture(1024)
	f.meetings.event = &ProcessedEvent{MeetingID: 42, Status: domain.StatusCompleted}
	res, err := f.uc.UploadMeeting(t.Context(), 7, UploadInput{
		Format: "ogg", SourceEventID: "evt-1", Content: strings.NewReader("OggS data"),
	})
	if err != nil || res.ID != 42 || res.Status != domain.StatusCompleted {
		t.Fatalf("want current status of 42, got res=%+v err=%v", res, err)
	}
	if len(f.jobs.created) != 0 || len(f.files.saved) != 0 {
		t.Fatal("redelivery must not create a job or keep a file")
	}
}

func TestRedeliveryAfterDelete(t *testing.T) {
	f := newUploadFixture(1024)
	f.meetings.event = &ProcessedEvent{MeetingID: 42, Deleted: true}
	res, err := f.uc.UploadMeeting(t.Context(), 7, UploadInput{
		Format: "ogg", SourceEventID: "evt-1", Content: strings.NewReader("OggS data"),
	})
	if !errors.Is(err, domain.ErrEventDeleted) || res.ID != 42 {
		t.Fatalf("want ErrEventDeleted with ID 42, got res=%+v err=%v", res, err)
	}
	if len(f.jobs.created) != 0 || len(f.files.saved) != 0 {
		t.Fatal("deleted-event redelivery must not create a job or keep a file")
	}
}

func TestUploadMeetingDuplicate(t *testing.T) {
	f := newUploadFixture(1024)
	f.meetings.dupID = 42
	res, err := f.uc.UploadMeeting(context.Background(), 7, UploadInput{
		Format: "ogg", SourceEventID: "evt-1", Content: strings.NewReader("OggS data"),
	})
	if err != nil {
		t.Fatalf("duplicate must return original ID, got error: %v", err)
	}
	if res.ID != 42 {
		t.Fatalf("res.ID = %d, want original 42", res.ID)
	}
	if len(f.jobs.created) != 0 || f.signal.wakes != 0 {
		t.Fatal("duplicate must not create a job or wake queue")
	}
	if len(f.files.deleted) != 1 || len(f.files.saved) != 0 {
		t.Fatal("duplicate must delete only the loser's file")
	}
}

func TestDuplicateCleanupFailureKeepsReceipt(t *testing.T) {
	f := newUploadFixture(1024)
	f.meetings.dupID = 42
	f.files.deleteErr = errors.New("delete denied")
	res, err := f.uc.UploadMeeting(t.Context(), 7, UploadInput{
		Format: "ogg", SourceEventID: "concurrent", Content: strings.NewReader("OggS data"),
	})
	if !errors.Is(err, f.files.deleteErr) || res.ID != 42 || res.Status != domain.StatusCompleted {
		t.Fatalf("missing receipt or cleanup error: result=%+v err=%v", res, err)
	}
	if len(f.jobs.created) != 0 || f.signal.wakes != 0 {
		t.Fatal("duplicate created or signalled a job")
	}
}

func TestUploadMeetingCommitUncertain(t *testing.T) {
	ctx := context.Background()

	committed := newUploadFixture(1024)
	committed.tx.commitErr = ErrCommitUncertain
	committed.meetings.exists = true
	res, err := committed.uc.UploadMeeting(ctx, 7, UploadInput{Format: "ogg", Content: strings.NewReader("OggS data")})
	if err != nil || res.ID == 0 {
		t.Fatalf("committed-but-uncertain must confirm: res=%+v err=%v", res, err)
	}
	if committed.signal.wakes != 1 || len(committed.files.deleted) != 0 {
		t.Fatal("committed data must wake once and keep the file")
	}

	notVisible := newUploadFixture(1024)
	notVisible.tx.commitErr = ErrCommitUncertain
	notVisible.meetings.exists = false
	if _, err = notVisible.uc.UploadMeeting(
		ctx,
		7,
		UploadInput{Format: "ogg", Content: strings.NewReader("OggS data")},
	); err == nil {
		t.Fatal("rolled-back uncertain commit must return error")
	}
	if len(notVisible.files.saved) != 1 || notVisible.signal.wakes != 0 {
		t.Fatal("negative visibility check must retain recording and not wake")
	}

	unreadable := newUploadFixture(1024)
	unreadable.tx.commitErr = ErrCommitUncertain
	unreadable.meetings.existsErr = errors.New("db down")
	if _, err = unreadable.uc.UploadMeeting(
		ctx,
		7,
		UploadInput{Format: "ogg", Content: strings.NewReader("OggS data")},
	); err == nil {
		t.Fatal("unreadable DB must return error without false confirmation")
	}
	if len(unreadable.files.saved) != 1 || len(unreadable.files.deleted) != 0 || unreadable.signal.wakes != 0 {
		t.Fatal("unreadable DB must keep the file and not wake")
	}
}

func TestUploadMeetingVoiceWithoutName(t *testing.T) {
	f := newUploadFixture(1024)
	res, err := f.uc.UploadMeeting(
		context.Background(),
		7,
		UploadInput{Format: "ogg", MIME: "audio/ogg", Content: strings.NewReader("OggS voice")},
	)
	if err != nil || res.ID == 0 {
		t.Fatalf("voice without name must be accepted: res=%+v err=%v", res, err)
	}
	if f.meetings.created[0].SourceName != "" {
		t.Fatal("voice message keeps empty source name")
	}
}

func TestUploadNormalizesMIME(t *testing.T) {
	cases := []struct {
		name       string
		declared   string
		wantStored string
	}{
		{"generic platform mime", "application/octet-stream", "audio/mpeg"},
		{"empty platform mime", "", "audio/mpeg"},
		{"canonical mime", "audio/mpeg", "audio/mpeg"},
		{"alternative mp3 mime", "audio/mp3", "audio/mpeg"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newUploadFixture(1024)
			res, err := f.uc.UploadMeeting(t.Context(), 7, UploadInput{
				SourceName: "meeting.mp3", Format: "mp3", MIME: tc.declared,
				Content: strings.NewReader("ID3 tag data"),
			})
			if err != nil || res.ID == 0 {
				t.Fatalf("upload: res=%+v err=%v", res, err)
			}
			if got := f.meetings.created[0].MIME; got != tc.wantStored {
				t.Fatalf("stored MIME = %q, want %q", got, tc.wantStored)
			}
		})
	}
}

func TestUploadRejectsEmptyFile(t *testing.T) {
	f := newUploadFixture(1024)
	_, err := f.uc.UploadMeeting(t.Context(), 7, UploadInput{
		SourceName: "meeting.ogg", Format: "ogg", Content: strings.NewReader(""),
	})
	if !errors.Is(err, domain.ErrEmptyRecording) {
		t.Fatalf("err = %v, want ErrEmptyRecording", err)
	}
	if len(f.files.saved) != 0 || len(f.meetings.created) != 0 || len(f.jobs.created) != 0 {
		t.Fatal("empty file must not be saved or create a meeting")
	}
}

func TestUploadRejectsContentMismatch(t *testing.T) {
	f := newUploadFixture(1024)
	_, err := f.uc.UploadMeeting(t.Context(), 7, UploadInput{
		SourceName: "meeting.mp3", Format: "mp3", Content: strings.NewReader("произвольный текст"),
	})
	if !errors.Is(err, domain.ErrContentMismatch) {
		t.Fatalf("err = %v, want ErrContentMismatch", err)
	}
	if len(f.files.saved) != 0 || len(f.meetings.created) != 0 || len(f.jobs.created) != 0 {
		t.Fatal("mismatched content must not be saved or create a meeting")
	}
}

func TestUploadSample(t *testing.T) {
	ctx := context.Background()

	ok := newUploadFixture(1024)
	ok.samples.data = "OggS sample audio"
	res, err := ok.uc.UploadSample(ctx, 7, "standup.ogg", "")
	if err != nil || res.ID == 0 {
		t.Fatalf("sample upload: res=%+v err=%v", res, err)
	}
	if ok.meetings.created[0].SourceName != "standup.ogg" {
		t.Fatal("sample keeps base name as source name")
	}

	missing := newUploadFixture(1024)
	missing.samples.err = domain.ErrFileNotFound
	if _, err = missing.uc.UploadSample(ctx, 7, "absent.ogg", ""); !errors.Is(err, domain.ErrFileNotFound) {
		t.Fatalf("err = %v, want ErrFileNotFound", err)
	}
	if len(missing.meetings.created) != 0 || len(missing.files.saved) != 0 {
		t.Fatal("missing sample must create nothing")
	}
}

func (f *fakeJobRepo) Stats(context.Context) (QueueStats, error) { return QueueStats{}, nil }

func TestDuplicateLookupFailure(t *testing.T) {
	f := newUploadFixture(1024)
	f.meetings.dupID = 42
	f.meetings.lookupErr = errors.New("status unavailable")
	res, err := f.uc.UploadMeeting(
		t.Context(),
		7,
		UploadInput{Format: "ogg", SourceEventID: "evt", Content: strings.NewReader("OggS")},
	)
	if !errors.Is(err, f.meetings.lookupErr) || res.ID != 0 {
		t.Fatalf("receipt=%+v err=%v", res, err)
	}
}
