//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/filestore"
	llmmock "keepquick/internal/adapter/llm/mock"
	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/samples"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/infra/system"
	"keepquick/internal/usecase"
)

// recoveryNoopSignal — сигнал очереди без воркера на этапе подготовки данных.
type recoveryNoopSignal struct{}

func (recoveryNoopSignal) Wake() {}

// recoverySpeechBehavior описывает один ответ Submit: идентификатор операции,
// признак завершённости и транскрипция результата.
type recoverySpeechBehavior struct {
	op         string
	completed  bool
	transcript domain.Transcript
}

// recoverySpeech — детерминированный speech-клиент e2e: Submit выдаёт операции
// по порядку подготовленных поведений, Status и Result отвечают по ID операции.
// Никаких сетевых вызовов.
type recoverySpeech struct {
	mu          sync.Mutex
	behaviors   []recoverySpeechBehavior
	transcripts map[string]domain.Transcript
	ready       map[string]bool

	submits  []string
	statuses []string
	results  []string
}

func newRecoverySpeech(
	behaviors []recoverySpeechBehavior, transcripts map[string]domain.Transcript, ready map[string]bool,
) *recoverySpeech {
	s := &recoverySpeech{
		behaviors:   behaviors,
		transcripts: make(map[string]domain.Transcript),
		ready:       map[string]bool{},
	}
	maps.Copy(s.transcripts, transcripts)
	maps.Copy(s.ready, ready)
	return s
}

func (s *recoverySpeech) Submit(_ context.Context, ref domain.AudioRef) (usecase.SpeechOperation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submits = append(s.submits, ref.SourceName)
	if len(s.behaviors) == 0 {
		return usecase.SpeechOperation{}, fmt.Errorf("unexpected submit of %q", ref.SourceName)
	}
	b := s.behaviors[0]
	s.behaviors = s.behaviors[1:]
	s.transcripts[b.op] = b.transcript
	return usecase.SpeechOperation{ID: b.op, Completed: b.completed}, nil
}

func (s *recoverySpeech) Status(_ context.Context, op string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statuses = append(s.statuses, op)
	return s.ready[op], nil
}

func (s *recoverySpeech) Result(_ context.Context, op string) (domain.Transcript, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results = append(s.results, op)
	tr, ok := s.transcripts[op]
	if !ok {
		return domain.Transcript{}, fmt.Errorf("no transcript for operation %q", op)
	}
	return tr, nil
}

func (s *recoverySpeech) snapshot() ([]string, []string, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.submits...), append([]string{}, s.statuses...), append([]string{}, s.results...)
}

// recoveryLLM — выжимка тестового клиента со счётчиком вызовов по тексту транскрипции.
type recoveryLLM struct {
	usecase.LLM

	mu    sync.Mutex
	calls []string
}

func newRecoveryLLM() *recoveryLLM { return &recoveryLLM{LLM: llmmock.New(0)} }

func (l *recoveryLLM) Summarize(ctx context.Context, transcript string) (domain.Summary, error) {
	l.mu.Lock()
	l.calls = append(l.calls, transcript)
	l.mu.Unlock()
	return l.LLM.Summarize(ctx, transcript)
}

func (l *recoveryLLM) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string{}, l.calls...)
}

func recoveryWaitCompleted(t *testing.T, pool *pgxpool.Pool, meetingID int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		var status string
		err := pool.QueryRow(context.Background(),
			`SELECT j.status FROM jobs j WHERE j.meeting_id = $1`, meetingID).Scan(&status)
		return err == nil && status == string(domain.StatusCompleted)
	}, 15*time.Second, 20*time.Millisecond, "meeting %d did not reach completed", meetingID)
}

func recoveryHistoryRows(t *testing.T, pool *pgxpool.Pool, meetingID int64, from string) int {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*) FROM job_status_history h JOIN jobs j ON j.id = h.job_id
		 WHERE j.meeting_id = $1 AND h.from_status = $2::job_status AND h.to_status = 'created'::job_status`,
		meetingID, from).Scan(&n))
	return n
}

func recoveryMeetingText(t *testing.T, pool *pgxpool.Pool, table string, meetingID int64) string {
	t.Helper()
	var text string
	require.NoError(t, pool.QueryRow(context.Background(),
		fmt.Sprintf(`SELECT text FROM %s WHERE meeting_id = $1`, table), meetingID).Scan(&text))
	return text
}

func TestRecoveryCompletesAbandonedJobs(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	testdata, err := filepath.Abs("../../testdata")
	require.NoError(t, err)

	users := postgres.NewUserRepository(pool)
	meetings := postgres.NewMeetingRepository(pool)
	jobsRepo := postgres.NewJobRepository(pool)
	resultsRepo := postgres.NewResultRepository(pool)
	tx := postgres.NewTxManager(pool)

	upload := usecase.NewUploadUseCase(
		domain.NewUploadPolicy([]string{"ogg"}, 20<<20),
		filestore.NewLocalFileStore(t.TempDir()),
		samples.NewLocalSampleSource(testdata),
		meetings, jobsRepo, tx, recoveryNoopSignal{}, nil,
	)
	user, err := usecase.NewUserUseCase(users, nil).RegisterUser(ctx, domain.PlatformTelegram, "recovery-e2e")
	require.NoError(t, err)

	var res [4]usecase.UploadResult
	for i := range res {
		res[i], err = upload.UploadSample(ctx, user.ID, "standup.ogg", fmt.Sprintf("recovery-e2e-%d", i))
		require.NoError(t, err)
	}
	resA, resB, resC, resD := res[0], res[1], res[2], res[3]

	inst1Speech := newRecoverySpeech([]recoverySpeechBehavior{
		{op: "op-b", completed: true,
			transcript: domain.Transcript{Text: "транскрипция-b", Provider: "mock", Model: "mock"}},
		{op: "op-c", completed: true,
			transcript: domain.Transcript{Text: "транскрипция-c", Provider: "mock", Model: "mock"}},
		{op: "op-d", completed: false,
			transcript: domain.Transcript{Text: "транскрипция-d", Provider: "mock", Model: "mock"}},
	}, nil, nil)
	inst1LLM := newRecoveryLLM()
	process1 := usecase.NewProcessJob(jobsRepo, resultsRepo, inst1Speech, inst1LLM, tx, 5*time.Second, 5*time.Second,
		usecase.WithSpeechPolling(system.Clock{}, 10*time.Millisecond, time.Hour))

	claimed, err := jobsRepo.Claim(ctx, 4, time.Hour)
	require.NoError(t, err)
	require.Len(t, claimed, 4)
	byMeeting := make(map[int64]domain.Job, len(claimed))
	for _, j := range claimed {
		byMeeting[j.MeetingID] = j
	}

	status, err := process1.ProcessJob(ctx, byMeeting[resB.ID])
	require.NoError(t, err)
	require.Equal(t, domain.StatusTranscribed, status)
	jobC := byMeeting[resC.ID]
	status, err = process1.ProcessJob(ctx, jobC)
	require.NoError(t, err)
	require.Equal(t, domain.StatusTranscribed, status)
	jobC.Status = status
	status, err = process1.ProcessJob(ctx, jobC)
	require.NoError(t, err)
	require.Equal(t, domain.StatusSummarized, status)
	jobD := byMeeting[resD.ID]
	status, err = process1.ProcessJob(ctx, jobD)
	require.NoError(t, err)
	require.Equal(t, domain.StatusCreated, status)
	var reclaimed []domain.Job
	require.Eventually(t, func() bool {
		reclaimed, err = jobsRepo.Claim(ctx, 1, time.Hour)
		return err == nil && len(reclaimed) == 1
	}, 5*time.Second, 5*time.Millisecond, "deferred job D must become claimable")
	require.Equal(t, resD.ID, reclaimed[0].MeetingID)
	require.Equal(t, "op-d", reclaimed[0].SpeechOperationID)
	require.False(t, reclaimed[0].SpeechDeadlineAt.IsZero())

	submits1, _, _ := inst1Speech.snapshot()
	require.Len(t, submits1, 3, "instance 1 submits B, C, D and never runs A")
	require.Len(t, inst1LLM.snapshot(), 1, "instance 1 summarizes only C")
	require.Equal(t, "транскрипция-b", recoveryMeetingText(t, pool, "transcripts", resB.ID))
	require.Equal(t, "Подготовленная выжимка тестового LLM-клиента.",
		recoveryMeetingText(t, pool, "summaries", resC.ID))

	_, err = pool.Exec(ctx,
		`UPDATE jobs SET locked_until = clock_timestamp() - interval '1 minute'
		 WHERE meeting_id = ANY($1)`, []int64{resA.ID, resB.ID, resC.ID, resD.ID})
	require.NoError(t, err)

	inst2Speech := newRecoverySpeech(
		[]recoverySpeechBehavior{
			{op: "op-a", completed: true,
				transcript: domain.Transcript{Text: "транскрипция-a", Provider: "mock", Model: "mock"}},
		},
		map[string]domain.Transcript{
			"op-d": {Text: "транскрипция-d", Provider: "mock", Model: "mock"},
		},
		map[string]bool{"op-d": true},
	)
	inst2LLM := newRecoveryLLM()
	process2 := usecase.NewProcessJob(jobsRepo, resultsRepo, inst2Speech, inst2LLM, tx, 5*time.Second, 5*time.Second,
		usecase.WithSpeechPolling(system.Clock{}, 10*time.Millisecond, time.Hour))
	queue := usecase.NewJobQueue(jobsRepo, tx, domain.RecoveryPolicy{})
	w := worker.New(queue, process2, worker.Options{
		Count: 2, PollInterval: 20 * time.Millisecond, Lease: 2 * time.Second, StepTimeout: 5 * time.Second,
	})
	recovery := worker.NewRecovery(queue, w, worker.RecoveryOptions{
		Interval: 50 * time.Millisecond, QueryTimeout: 5 * time.Second,
	})

	runCtx, stop := context.WithCancel(ctx)
	workerDone, recoveryDone := make(chan struct{}), make(chan struct{})
	go func() { defer close(workerDone); w.Run(runCtx) }()
	go func() { defer close(recoveryDone); recovery.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		<-workerDone
		<-recoveryDone
	})

	for _, r := range res {
		recoveryWaitCompleted(t, pool, r.ID)
	}

	require.Equal(t, 1, recoveryHistoryRows(t, pool, resA.ID, "processing"))
	require.Equal(t, 1, recoveryHistoryRows(t, pool, resB.ID, "transcribed"))
	require.Equal(t, 1, recoveryHistoryRows(t, pool, resC.ID, "summarized"))
	require.Equal(t, 2, recoveryHistoryRows(t, pool, resD.ID, "processing"))

	for _, r := range res {
		var attempts int
		require.NoError(t, pool.QueryRow(context.Background(),
			`SELECT attempts FROM jobs j WHERE j.meeting_id = $1`, r.ID).Scan(&attempts))
		require.Zero(t, attempts)
	}

	submits2, statuses2, results2 := inst2Speech.snapshot()
	require.Len(t, submits2, 1, "only A without a saved transcript is resubmitted")
	require.Contains(t, statuses2, "op-d", "recovered operation is polled, not resubmitted")
	require.ElementsMatch(t, []string{"op-a", "op-d"}, results2)
	require.ElementsMatch(t, []string{
		"транскрипция-a", "транскрипция-b", "транскрипция-d",
	}, inst2LLM.snapshot(), "C with a saved summary must not be summarized again")

	require.Equal(t, "транскрипция-b", recoveryMeetingText(t, pool, "transcripts", resB.ID))
	require.Equal(t, "Подготовленная выжимка тестового LLM-клиента.",
		recoveryMeetingText(t, pool, "summaries", resC.ID))
	require.Equal(t, "транскрипция-c", recoveryMeetingText(t, pool, "transcripts", resC.ID))
}
