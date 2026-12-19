// Command keepquick запускает ботов и фоновую обработку.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/filestore"
	llmmock "keepquick/internal/adapter/llm/mock"
	llmopenai "keepquick/internal/adapter/llm/openai"
	"keepquick/internal/adapter/notifier"
	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/samples"
	speechmock "keepquick/internal/adapter/speech/mock"
	"keepquick/internal/adapter/speech/yandex"
	"keepquick/internal/adapter/transport/telegram"
	"keepquick/internal/adapter/transport/vk"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/config"
	"keepquick/internal/domain"
	"keepquick/internal/infra/httpserver"
	infraLogger "keepquick/internal/infra/logger"
	"keepquick/internal/infra/metrics"
	"keepquick/internal/infra/system"
	"keepquick/internal/usecase"
)

func main() {
	os.Exit(exitCode())
}

func exitCode() int {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		if err := runMigrate(ctx, logger, os.Args[2:], os.LookupEnv, os.Stdout); err != nil {
			return 1
		}
		return 0
	}
	if err := run(ctx, logger); err != nil {
		logger.ErrorContext(ctx, "application failed", "error_code", "application_failed")
		return 1
	}
	return 0
}

func run(ctx context.Context, logger *slog.Logger) error {
	return runApp(ctx, logger, os.Stderr)
}

func runApp(ctx context.Context, logger *slog.Logger, logOutput io.Writer) error {
	cfg, err := config.Load()
	if err != nil {
		logger.ErrorContext(
			ctx,
			"invalid application configuration",
			"error_code",
			"config_invalid",
			"parameter",
			configParameter(err),
		)
		return fmt.Errorf("invalid application configuration: %w", err)
	}
	bots, err := config.LoadBots()
	if err != nil {
		logger.ErrorContext(
			ctx,
			"invalid bot configuration",
			"error_code",
			"config_invalid",
			"parameter",
			configParameter(err),
		)
		return fmt.Errorf("load bot configuration: %w", err)
	}
	if err = cfg.ValidateOrphanSweep(bots); err != nil {
		logger.ErrorContext(
			ctx,
			"invalid application configuration",
			"error_code",
			"config_invalid",
			"parameter",
			configParameter(err),
		)
		return fmt.Errorf("invalid application configuration: %w", err)
	}
	providers, err := config.LoadProviders(cfg)
	if err != nil {
		logger.ErrorContext(
			ctx,
			"invalid provider configuration",
			"error_code",
			"config_invalid",
			"parameter",
			configParameter(err),
		)
		return fmt.Errorf("load provider configuration: %w", err)
	}
	logger = infraLogger.New(logOutput, cfg.LogLevel)
	pool, err := connect(ctx, bots)
	if err != nil {
		if validation, ok := errors.AsType[*config.ValidationError](err); ok {
			logger.ErrorContext(
				ctx,
				"invalid database configuration",
				"error_code",
				"config_invalid",
				"parameter",
				validation.Key,
			)
		}
		return err
	}
	defer pool.Close()

	if bots.MigrateOnStart {
		if migErr := migrateOnStart(ctx, bots, logger); migErr != nil {
			return migErr
		}
	}

	m := metrics.New()
	notify := notifier.New(logger)
	handler, jobs, cleanup, recovery, stats := assemble(cfg, bots, providers, pool, logger, m, notify)
	bots.MaxResponseBytes = cfg.MaxResponseBytes
	logger.DebugContext(ctx, "response limits configured", "max_response_bytes", cfg.MaxResponseBytes)
	bots.CommandBudget = bots.CommandTimeout + bots.DownloadTimeout + cfg.LLMChatTimeout
	diagnostics := &diagnosticsRuntime{
		addr: cfg.OpsAddr,
		opts: httpserver.Options{
			Database:        pool.Ping,
			LastTick:        jobs.LastTick,
			QueryTimeout:    bots.DBTimeout,
			Freshness:       3*cfg.WorkerPollInterval + bots.DBTimeout,
			ShutdownTimeout: bots.ShutdownTimeout,
			Metrics:         m.Handler(),
		},
		stats: stats,
	}
	return runBots(ctx, bots, handler, jobs, cleanup, recovery, logger, diagnostics, notify)
}

func connect(ctx context.Context, cfg config.Bots) (*pgxpool.Pool, error) {
	opts, err := pgxpool.ParseConfig(cfg.DatabaseURL.Value())
	if err != nil {
		return nil, &config.ValidationError{Key: "DATABASE_URL", Message: "config: invalid DATABASE_URL"}
	}
	opts.ConnConfig.ConnectTimeout = cfg.DBTimeout
	opts.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(max(1, cfg.DBTimeout.Milliseconds()), 10)
	ctx, cancel := context.WithTimeout(ctx, cfg.DBTimeout)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, opts)
	if err != nil {
		return nil, errors.New("database pool initialization failed")
	}
	if pingErr := pool.Ping(ctx); pingErr != nil {
		pool.Close()
		return nil, errors.New("database connection failed")
	}
	return pool, nil
}

func assemble(
	cfg config.Config,
	bots config.Bots,
	providers config.Providers,
	pool *pgxpool.Pool,
	logger *slog.Logger,
	m *metrics.Metrics,
	notify *notifier.Notifier,
) (*command.Handler, *worker.Worker, runner, *worker.Recovery, *worker.Stats) {
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	files := filestore.NewLocalFileStore(cfg.FileStoreDir)
	speech, llm := processingClients(cfg, providers, files)
	speech = m.Speech(speech, cfg.SpeechProvider, logger)
	llm = m.LLM(llm, cfg.LLMProvider, logger)
	options := append(processOptions(cfg, providers),
		usecase.WithProcessLogger(logger, system.Clock{}),
		usecase.WithNotifier(notify, cfg.NotifyTimeout))
	process := usecase.NewProcessJob(jobs, postgres.NewResultRepository(pool), speech, llm, tx,
		cfg.SpeechTimeout, cfg.LLMSummaryTimeout, options...)
	queue := usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{MaxReturns: cfg.RecoveryMaxReturns},
		usecase.WithQueueNotifier(notify, cfg.NotifyTimeout), usecase.WithQueueLogger(logger))
	w := worker.New(queue, process, worker.Options{
		Count: cfg.WorkerCount, PollInterval: cfg.WorkerPollInterval, Lease: cfg.WorkerLease,
		StepTimeout: stepTimeout(cfg),
		Metrics:     m, Logger: logger,
	})
	policy := domain.NewUploadPolicy(cfg.UploadFormats, cfg.MaxFileSizeBytes)
	meetings := postgres.NewMeetingRepository(pool)
	uploads := usecase.NewUploadUseCase(policy, files,
		samples.NewLocalSampleSource(cfg.TestDataDir), meetings, jobs, tx, w, logger)
	manager := meetingManager{
		retry:  usecase.NewRetryMeeting(jobs, tx, w),
		delete: usecase.NewDeleteMeeting(meetings, tx),
	}
	users := usecase.NewUserUseCase(postgres.NewUserRepository(pool), logger)
	reader := postgres.NewMeetingReader(pool, bots.DBTimeout)
	queries := usecase.NewMeetingQueries(reader, bots.PageSize)
	search := usecase.NewMeetingSearcher(reader, cfg.SearchLimit)
	chats := usecase.NewChatUseCase(reader, reader, llm, postgres.NewChatRepository(pool, bots.DBTimeout),
		cfg.LLMContextChars, cfg.LLMChatTimeout, usecase.WithChatLogger(logger))
	events := postgres.NewProcessedEventRepository(pool)
	delivery := usecase.NewCommandDelivery(events, usecase.WithCommandLease(command.DeliveryLease(bots.CommandTimeout)))
	handler := command.New(users, uploads, queries, search, chats, manager, command.Options{
		Delivery: delivery,
		Formats:  cfg.UploadFormats, MaxBytes: cfg.MaxFileSizeBytes, Logger: logger,
	})
	cleanupUseCase := usecase.NewCleanup(postgres.NewCleanupRepository(pool), files, tx, system.Clock{},
		usecase.CleanupOptions{
			Lease: cfg.FileCleanupLease, Timeout: cfg.FileCleanupTimeout,
			RetryInterval: cfg.FileCleanupRetryInterval, Logger: logger,
		})
	cleanup := worker.NewCleanupWorker(cleanupUseCase, worker.CleanupOptions{
		PollInterval: cfg.FileCleanupPollInterval,
		Logger:       logger,
	})
	purgeUseCase := usecase.NewProcessedEventsPurge(events,
		system.Clock{}, cfg.ProcessedEventTTL)
	purge := worker.NewPurgeWorker(purgeUseCase, worker.PurgeOptions{
		Interval: cfg.ProcessedEventPurgeInterval, Logger: logger,
	})
	sweepUseCase := usecase.NewOrphanSweep(files, postgres.NewFileReferenceRepository(pool),
		system.Clock{}, cfg.OrphanFileMinAge, logger)
	sweep := worker.NewSweepWorker(sweepUseCase, worker.SweepOptions{
		Interval: cfg.OrphanFileSweepInterval, Logger: logger,
	})
	recovery := worker.NewRecovery(queue, w, worker.RecoveryOptions{
		Interval: cfg.RecoveryInterval, QueryTimeout: bots.DBTimeout, Logger: logger,
	})
	stats := worker.NewStats(queue, m, worker.StatsOptions{
		Interval: cfg.QueueStatsInterval, QueryTimeout: bots.DBTimeout, Logger: logger,
	})
	return handler, w, housekeeping{cleanup, purge, sweep}, recovery, stats
}

type runner interface {
	Run(ctx context.Context)
}

type housekeeping []runner

func (h housekeeping) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, r := range h {
		wg.Go(func() { r.Run(ctx) })
	}
	wg.Wait()
}

// processOptions собирает опции сценария обработки: опрос speech, политику повторов очереди и
// деление длинной транскрипции на части.
func processOptions(cfg config.Config, providers config.Providers) []usecase.ProcessJobOption {
	return []usecase.ProcessJobOption{
		usecase.WithSpeechPolling(system.Clock{}, providers.SpeechPoll, providers.SpeechWait),
		usecase.WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: providers.RetryAttempts, BaseDelay: providers.RetryBase, MaxDelay: providers.RetryMax,
		}, rand.Float64),
		usecase.WithChunkedSummarization(cfg.LLMChunkChars, cfg.LLMMaxCalls),
	}
}

// stepTimeout задаёт бюджет одного шага воркера: суммаризация по частям делает до LLMMaxCalls
// последовательных вызовов, каждый ограничен LLMSummaryTimeout.
func stepTimeout(cfg config.Config) time.Duration {
	return max(cfg.SpeechTimeout, cfg.LLMSummaryTimeout*time.Duration(cfg.LLMMaxCalls))
}

// llmClient объединяет контракты выжимки и ответа: провайдер выбирается в точке сборки.
type llmClient interface {
	usecase.LLM
	usecase.Answerer
}

// meetingManager объединяет сценарии управления встречей для общего обработчика команд.
type meetingManager struct {
	retry  *usecase.RetryMeeting
	delete *usecase.DeleteMeeting
}

// RetryMeeting делегирует повтор встречи сценарию usecase, не дублируя контекст ошибки.
func (m meetingManager) RetryMeeting(ctx context.Context, owner, id int64) (domain.JobStatus, error) {
	//nolint:wrapcheck // сценарий уже добавляет контекст «retry meeting:» (см. комментарий к типу)
	return m.retry.RetryMeeting(ctx, owner, id)
}

// DeleteMeeting делегирует удаление встречи сценарию usecase, не дублируя контекст ошибки.
func (m meetingManager) DeleteMeeting(ctx context.Context, owner, id int64) error {
	//nolint:wrapcheck // сценарий уже добавляет контекст «delete meeting:» (см. комментарий к типу)
	return m.delete.DeleteMeeting(ctx, owner, id)
}

func processingClients(
	cfg config.Config, providers config.Providers, files *filestore.LocalFileStore,
) (usecase.SpeechRecognizer, llmClient) {
	var speech usecase.SpeechRecognizer = speechmock.New(cfg.TestDataDir, cfg.MockDelay)
	if cfg.SpeechProvider == "yandex" {
		speech = yandex.New(files, newHTTPClient(cfg.SpeechTimeout), yandex.Options{
			MaxResponseBytes: cfg.MaxResponseBytes,
			APIKey:           providers.YandexKey.Value(),
			FolderID:         providers.YandexFolder,
			Model:            providers.YandexModel,
		})
	}
	var llm llmClient = llmmock.New(cfg.MockDelay)
	if cfg.LLMProvider == "openai" {
		llm = llmopenai.New(
			&http.Client{Timeout: max(cfg.LLMSummaryTimeout, cfg.LLMChatTimeout)},
			providers.LLMURL, providers.LLMKey.Value(), providers.LLMModel,
		).WithMaxResponseBytes(cfg.MaxResponseBytes)
	}
	return speech, llm
}

func runBots(
	parent context.Context,
	cfg config.Bots,
	handler *command.Handler,
	jobs *worker.Worker,
	cleanup runner,
	recovery *worker.Recovery,
	logger *slog.Logger,
	diagnostics *diagnosticsRuntime,
	notify *notifier.Notifier,
) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	ops, opsListener, stats, opsErr := startDiagnostics(ctx, diagnostics)
	if opsErr != nil {
		return opsErr
	}
	if opsListener != nil {
		defer opsListener.Close()
	}

	var server *http.Server
	var listener net.Listener
	var vkBot *vk.Bot
	if cfg.VKEnabled {
		var err error
		listener, err = (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HTTPAddr)
		if err != nil {
			return fmt.Errorf("listen for VK callbacks: %w", err)
		}
		server, vkBot = vkServer(ctx, cfg, handler, logger)
	}
	var telegramBot *telegram.Bot
	if cfg.TelegramEnabled {
		telegramBot = newTelegramBot(cfg, handler, logger)
	}
	registerSenders(notify, telegramBot, vkBot)

	var workers sync.WaitGroup
	startBackground(ctx, &workers, jobs, cleanup, recovery, telegramBot, stats)
	var servers []func() error
	if ops != nil {
		servers = append(servers, func() error { return ops.Run(ctx, opsListener) })
	}
	if server != nil {
		servers = append(servers, func() error { return server.Serve(listener) })
	}
	serveErr := startHTTPServers(&workers, servers)
	runErr := waitForShutdown(ctx, cancel, cfg.ShutdownTimeout, server, serveErr)
	workers.Wait()
	if logger != nil {
		logger.InfoContext(ctx, "application stopped", "component", "main")
	}
	return runErr
}

type diagnosticsRuntime struct {
	addr  string
	opts  httpserver.Options
	stats *worker.Stats
}

func startDiagnostics(
	ctx context.Context,
	runtime *diagnosticsRuntime,
) (*httpserver.Server, net.Listener, *worker.Stats, error) {
	if runtime == nil {
		return nil, nil, nil, nil
	}
	d := runtime
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", d.addr)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("listen for diagnostics: %w", err)
	}
	return httpserver.New(ctx, d.opts), listener, d.stats, nil
}

func configParameter(err error) string {
	if invalid, ok := errors.AsType[*config.ValidationError](err); ok {
		return invalid.Key
	}
	return "configuration"
}

func startHTTPServers(workers *sync.WaitGroup, servers []func() error) <-chan error {
	results := make(chan error, len(servers))
	for _, runServer := range servers {
		workers.Go(func() { results <- runServer() })
	}
	return results
}

// newTelegramBot собирает Telegram-транспорт; клиент опроса живёт не меньше 30s.
func newTelegramBot(cfg config.Bots, handler *command.Handler, logger *slog.Logger) *telegram.Bot {
	const minimumPollTimeout = 30 * time.Second
	return telegram.New(handler, telegram.Options{
		MaxResponseBytes: cfg.MaxResponseBytes,
		Token:            cfg.TelegramToken.Value(),
		CommandTimeout:   commandBudget(cfg),
		SendTimeout:      cfg.SendTimeout,
		Logger:           logger,
		Client:           newHTTPClient(max(minimumPollTimeout, cfg.SendTimeout)),
		Downloads:        newHTTPClient(cfg.DownloadTimeout),
	})
}

func commandBudget(cfg config.Bots) time.Duration {
	if cfg.CommandBudget > 0 {
		return cfg.CommandBudget
	}
	return cfg.CommandTimeout
}

// registerSenders подключает включённые транспорты к notifier; отключённый транспорт не
// регистрируется, и уведомления его пользователей пропускаются.
func registerSenders(n *notifier.Notifier, telegramBot *telegram.Bot, vkBot *vk.Bot) {
	if telegramBot != nil {
		n.Register(domain.PlatformTelegram, telegramBot)
	}
	if vkBot != nil {
		n.Register(domain.PlatformVK, vkBot)
	}
}

func vkServer(
	ctx context.Context, cfg config.Bots, handler *command.Handler, logger *slog.Logger,
) (*http.Server, *vk.Bot) {
	const callbackWriteMargin = time.Second
	bot := vk.New(handler, vk.Options{
		MaxResponseBytes: cfg.MaxResponseBytes,
		Token:            cfg.VKToken.Value(), Secret: cfg.VKSecret.Value(), Confirmation: cfg.VKConfirmation.Value(),
		CommandTimeout: commandBudget(cfg), SendTimeout: cfg.SendTimeout, Logger: logger,
		Client: newHTTPClient(cfg.SendTimeout), Downloads: newHTTPClient(cfg.DownloadTimeout),
	})
	mux := http.NewServeMux()
	mux.Handle("/vk/callback", bot)
	return &http.Server{
		Handler: mux, ReadHeaderTimeout: cfg.CommandTimeout, ReadTimeout: cfg.CommandTimeout,
		WriteTimeout: commandBudget(cfg) + cfg.SendTimeout + callbackWriteMargin,
		IdleTimeout:  cfg.CommandTimeout,
		BaseContext:  func(net.Listener) context.Context { return ctx },
	}, bot
}

func startBackground(
	ctx context.Context,
	wg *sync.WaitGroup,
	jobs *worker.Worker,
	cleanup runner,
	recovery *worker.Recovery,
	bot *telegram.Bot,
	stats *worker.Stats,
) {
	wg.Go(func() { jobs.Run(ctx) })
	if cleanup != nil {
		wg.Go(func() { cleanup.Run(ctx) })
	}
	if recovery != nil {
		wg.Go(func() { recovery.Run(ctx) })
	}
	if bot != nil {
		wg.Go(func() { bot.Run(ctx) })
	}
	if stats != nil {
		wg.Go(func() { stats.Run(ctx) })
	}
}

func waitForShutdown(
	ctx context.Context,
	cancel context.CancelFunc,
	timeout time.Duration,
	server *http.Server,
	served <-chan error,
) error {
	var runErr error
	select {
	case <-ctx.Done():
	case err := <-served:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("HTTP server: %w", err)
		}
	}
	cancel()
	if server != nil {
		shutdown, stop := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer stop()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(runErr, err, server.Close())
		}
	}
	return runErr
}
