package usecase

import (
	"context"
	"errors"
	"io"
	"time"

	"keepquick/internal/domain"
)

// ErrCommitUncertain помечает ошибку фазы коммита: данные могли быть записаны, исход неизвестен.
var ErrCommitUncertain = errors.New("commit outcome unknown")

// UserRepository разрешает владельца по паре платформа + внешний ID.
type UserRepository interface {
	GetOrCreate(ctx context.Context, platform domain.Platform, externalID string) (domain.User, error)
}

// MeetingRepository создаёт встречу и проверяет её существование у владельца.
type MeetingRepository interface {
	// FindEvent возвращает ProcessedEvent по событию владельца; при отсутствии события — domain.ErrNotFound.
	FindEvent(ctx context.Context, owner int64, eventID string) (ProcessedEvent, error)
	Create(ctx context.Context, owner int64, meeting domain.Meeting) (domain.Meeting, error)
	Exists(ctx context.Context, owner int64, id int64) (bool, error)
	// Delete удаляет встречу владельца и ставит задание очистки файла одной SQL-командой.
	Delete(ctx context.Context, owner int64, id int64) error
}

// MeetingReader читает встречи по владельцу.
type MeetingReader interface {
	ListByOwner(ctx context.Context, owner, offset int64, limit int) ([]MeetingView, error)
	CountByOwner(ctx context.Context, owner int64) (int64, error)
	ReadStatus(ctx context.Context, owner, id int64) (StatusView, error)
	ReadContent(ctx context.Context, owner, id int64) (MeetingContent, error)
}

// MeetingSearch ищет встречи владельца по транскрипциям и выжимкам.
type MeetingSearch interface {
	Search(ctx context.Context, owner int64, q SearchQuery) ([]SearchHit, error)
}

// MeetingContentReader читает материалы одной встречи владельца; чужая и отсутствующая встреча
// одинаково возвращают domain.ErrNotFound.
type MeetingContentReader interface {
	ReadChatContent(ctx context.Context, owner, id int64, question string) (MeetingContent, error)
}

// JobRepository создаёт задачу встречи с начальной записью истории.
type JobRepository interface {
	// Stats читает системную статистику очереди без владельца.
	Stats(ctx context.Context) (QueueStats, error)
	Create(ctx context.Context, owner int64, meetingID int64) (domain.Job, error)
	// Requeue возвращает задачу владельца из failed в created со сбросом attempts.
	Requeue(ctx context.Context, owner int64, id int64) (domain.JobStatus, error)
	// Claim монотонно увеличивает claim_id и пишет историю created → processing.
	Claim(ctx context.Context, limit int, lease time.Duration) ([]domain.Job, error)
	// Extend продлевает аренду текущего захвата; 0 строк → domain.ErrLeaseLost.
	Extend(ctx context.Context, id int64, claimID int64, lease time.Duration) error
	// Transition меняет статус с точным from и пишет историю; 0 строк → domain.ErrLeaseLost.
	Transition(ctx context.Context, id int64, claimID int64, from, to domain.JobStatus, opts TransitionOpts) error
	// ReleaseExpired системно возвращает задачи активных статусов с истёкшей арендой
	ReleaseExpired(ctx context.Context, policy domain.RecoveryPolicy) (Released, error)
}

// Released — результат ReleaseExpired после коммита: Returned считает только возвраты в created;
// Failed — задачи, завершённые в failed/recovery_limit_exceeded, с получателем и кодом причины из
// той же команды SQL, без запросов после коммита.
type Released struct {
	Returned int
	Failed   []FailedJob
}

// FailedJob — задача, завершённая восстановлением: получатель разрешён в команде SQL.
type FailedJob struct {
	MeetingID int64
	Owner     domain.User
	Reason    string
}

// CleanupQueue — системный порт служебной очереди очистки файлов.
type CleanupQueue interface {
	// Claim захватывает одно готовое задание: claim_id + 1, аренда; false — готовых заданий нет.
	Claim(ctx context.Context, lease time.Duration) (domain.CleanupJob, bool, error)
	// Complete удаляет задание; устаревший claim_id или истёкшая аренда → domain.ErrLeaseLost.
	Complete(ctx context.Context, id int64, claimID int64) error
	// Postpone переносит срок и снимает аренду; устаревший claim_id или истёкшая аренда → domain.ErrLeaseLost.
	Postpone(ctx context.Context, id int64, claimID int64, nextRunAt time.Time) error
}

// SpeechPairAction — операция над парой (speech_operation_id, speech_deadline_at) при переходе.
type SpeechPairAction int

// Операции над парой: не менять, установить, очистить.
const (
	SpeechPairKeep SpeechPairAction = iota
	SpeechPairSet
	SpeechPairClear
)

// TransitionOpts — дополнительные поля перехода. Срок аренды определяется целевым статусом.
type TransitionOpts struct {
	AttemptsDelta     int
	ErrorCode         string
	ErrorMessage      string
	NextRunAt         *time.Time
	SpeechPair        SpeechPairAction
	SpeechOperationID string
	SpeechDeadlineAt  time.Time
}

// ResultRepository сохраняет результаты шагов и читает состояние для следующего шага.
type ResultRepository interface {
	SaveTranscript(ctx context.Context, id int64, t domain.Transcript) error // upsert
	SaveSummary(ctx context.Context, id int64, s domain.Summary) error       // upsert
	// LoadForStep: нет встречи → domain.ErrNotFound.
	LoadForStep(ctx context.Context, id int64) (StepInput, error)
}

// StepInput — состояние встречи для выбора шага: владелец, файл и сохранённые результаты.
type StepInput struct {
	Owner        domain.User
	Audio        domain.AudioRef
	Transcript   *domain.Transcript
	SummarySaved bool
	Summary      *domain.Summary
}

// SpeechOperation — результат отправки файла на распознавание.
type SpeechOperation struct {
	ID        string
	Completed bool
}

// SpeechRecognizer распознаёт речь: отправка файла и получение результата.
type SpeechRecognizer interface {
	Submit(ctx context.Context, f domain.AudioRef) (SpeechOperation, error)
	Result(ctx context.Context, op string) (domain.Transcript, error)
}

// AsyncSpeechRecognizer добавляет статус операции, которая переживает запуск воркера.
type AsyncSpeechRecognizer interface {
	SpeechRecognizer
	Status(ctx context.Context, op string) (bool, error)
}

// LLM строит выжимку по транскрипции.
type LLM interface {
	Summarize(ctx context.Context, transcript string) (domain.Summary, error)
}

// ContextDoc — материал одной встречи, передаваемый отвечающему клиенту.
type ContextDoc struct {
	MeetingID int64
	Text      string
}

// Answerer отвечает на вопрос по переданным материалам; контракт суммаризации остаётся отдельным,
// чтобы воркер не зависел от ответа.
type Answerer interface {
	Answer(ctx context.Context, question string, docs []ContextDoc) (string, error)
}

// ChatMessage — пара вопроса и ответа владельца; MeetingID nil для вопроса по архиву.
type ChatMessage struct {
	Owner     int64
	MeetingID *int64
	Question  string
	Answer    string
}

// ChatRepository сохраняет историю вопросов владельца.
type ChatRepository interface {
	Save(ctx context.Context, m ChatMessage) error
}

// Clock даёт текущее время сценариям; ожидание строится в adapter/worker.
type Clock interface {
	Now() time.Time
}

// TxManager выполняет fn в одной транзакции, передавая её через context.
type TxManager interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}

// FileStore сохраняет поток под системным ключом и удаляет файл.
type FileStore interface {
	Save(ctx context.Context, key string, stream io.Reader) error
	Delete(ctx context.Context, key string) error
}

// StoredFile содержит ключ файла и время его последнего изменения.
type StoredFile struct {
	Key     string
	ModTime time.Time
}

// FileLister перечисляет файлы хранилища партиями.
type FileLister interface {
	List(ctx context.Context, batch int, yield func([]StoredFile) error) error
}

// FileReferences определяет, на какие из переданных ключей есть ссылки.
type FileReferences interface {
	ReferencedKeys(ctx context.Context, keys []string) ([]string, error)
}

// SampleSource открывает образец только внутри каталога тестовых данных.
type SampleSource interface {
	Open(ctx context.Context, name string) (io.ReadCloser, error)
}

// JobSignal сообщает воркерам о новой задаче после коммита.
type JobSignal interface {
	Wake()
}

// NotifyKind — вид уведомления о статусе встречи.
type NotifyKind string

// Виды уведомлений: начало обработки, завершение, ошибка.
const (
	NotifyStarted   NotifyKind = "started"
	NotifyCompleted NotifyKind = "completed"
	NotifyFailed    NotifyKind = "failed"
)

// NotifyEvent — событие уведомления: ID встречи, выжимка для completed и код причины для failed из
// общей классификации ProviderErrorCode.
type NotifyEvent struct {
	Kind      NotifyKind
	MeetingID int64
	Summary   domain.Summary
	Reason    string
}

// Notifier доставляет уведомление пользователю на его платформе.
type Notifier interface {
	Notify(ctx context.Context, to domain.User, event NotifyEvent)
}

// UploadInput — данные приёма записи: поток вложения или образца.
type UploadInput struct {
	SourceName    string
	Format        string
	MIME          string
	DeclaredSize  int64
	SourceEventID string
	Content       io.Reader
}

// UploadResult — подтверждение приёма: ID встречи и статус.
type UploadResult struct {
	ID     int64
	Status domain.JobStatus
}

// ProcessedEvent содержит сведения о встрече, связанной с обработанным событием.
type ProcessedEvent struct {
	MeetingID int64
	Status    domain.JobStatus
	Deleted   bool
}

// ProcessedEventPurger удаляет записи об обработанных событиях старше заданной даты.
type ProcessedEventPurger interface {
	PurgeProcessedEvents(ctx context.Context, before time.Time) (int64, error)
}

// CommandEvents резервирует события команд и хранит их ответы для повторной доставки.
type CommandEvents interface {
	// ClaimCommand резервирует событие на lease или возвращает сохранённый ответ.
	ClaimCommand(ctx context.Context, owner int64, eventID string, lease time.Duration) (CommandClaim, error)
	// CompleteCommand сохраняет ответ выполненной команды вместе с event_id;
	// устаревший claimedAt или отсутствующая запись → domain.ErrLeaseLost.
	CompleteCommand(ctx context.Context, owner int64, eventID string, claimedAt time.Time, reply CommandReply) error
}
