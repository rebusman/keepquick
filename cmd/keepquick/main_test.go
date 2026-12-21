package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/filestore"
	llmmock "keepquick/internal/adapter/llm/mock"
	llmopenai "keepquick/internal/adapter/llm/openai"
	"keepquick/internal/adapter/notifier"
	speechmock "keepquick/internal/adapter/speech/mock"
	"keepquick/internal/adapter/speech/yandex"
	"keepquick/internal/adapter/transport/telegram"
	"keepquick/internal/adapter/transport/vk"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/config"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func TestProcessingClientsSelectIndependently(t *testing.T) {
	files := filestore.NewLocalFileStore(t.TempDir())
	speech, llm := processingClients(
		config.Config{SpeechProvider: "yandex", LLMProvider: "mock"}, config.Providers{}, files,
	)
	require.IsType(t, &yandex.Client{}, speech)
	require.IsType(t, &llmmock.Client{}, llm)
	speech, llm = processingClients(
		config.Config{SpeechProvider: "mock", LLMProvider: "openai"}, config.Providers{}, files,
	)
	require.IsType(t, &speechmock.Client{}, speech)
	require.IsType(t, &llmopenai.Client{}, llm)
}

type emptyQueue struct{ started chan struct{} }

func (q emptyQueue) ClaimJobs(context.Context, int, time.Duration) ([]domain.Job, error) {
	select {
	case q.started <- struct{}{}:
	default:
	}
	return nil, nil
}
func (emptyQueue) ExtendLease(context.Context, int64, int64, time.Duration) error { return nil }

type recordingRecoverer struct {
	started chan struct{}
	calls   chan struct{}
}

func (r recordingRecoverer) RecoverJobs(context.Context) (int, error) {
	select {
	case r.started <- struct{}{}:
	default:
	}
	select {
	case r.calls <- struct{}{}:
	default:
	}
	return 0, nil
}

func TestRunBotsStartsAndStopsRecovery(t *testing.T) {
	cfg := config.Bots{
		VKEnabled: true, HTTPAddr: "127.0.0.1:0", VKSecret: "local", CommandTimeout: time.Second,
		ShutdownTimeout: time.Second, DownloadTimeout: time.Second,
	}
	logger := slog.New(slog.DiscardHandler)
	started := make(chan struct{}, 1)
	w := worker.New(emptyQueue{started: started}, nil, worker.Options{
		Count: 1, Lease: time.Second, PollInterval: time.Second, StepTimeout: time.Second,
	})
	w.Wake()

	rec := recordingRecoverer{started: make(chan struct{}, 1), calls: make(chan struct{}, 16)}
	recovery := worker.NewRecovery(rec, w, worker.RecoveryOptions{
		Interval: time.Hour, QueryTimeout: time.Second,
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runBots(ctx, cfg, nil, w, nil, recovery, logger, nil, notifier.New(nil)) }()

	select {
	case <-started:
	case err := <-done:
		t.Fatalf("application exited during startup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("application did not start")
	}
	select {
	case <-rec.started:
	case err := <-done:
		t.Fatalf("application exited before the first recovery pass: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("recovery first pass did not start")
	}
	select {
	case <-rec.calls:
	case <-time.After(5 * time.Second):
		t.Fatal("first recovery pass did not finish")
	}

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("application did not stop")
	}
	if len(rec.calls) != 0 {
		t.Fatalf("stopped recovery must not run new attempts, got %d", len(rec.calls))
	}
}

func TestVKServerLifecycle(t *testing.T) {
	cfg := config.Bots{
		VKEnabled: true, HTTPAddr: "127.0.0.1:0", VKSecret: "local", CommandTimeout: time.Second,
		ShutdownTimeout: time.Second, DownloadTimeout: time.Second,
	}
	logger := slog.New(slog.DiscardHandler)
	server, _ := vkServer(t.Context(), cfg, nil, logger)
	_, pattern := server.Handler.(*http.ServeMux).Handler(httptest.NewRequest(http.MethodPost, "/vk/callback", nil))
	require.Equal(t, "/vk/callback", pattern)

	started := make(chan struct{}, 1)
	w := worker.New(
		emptyQueue{started: started},
		nil,
		worker.Options{Count: 1, Lease: time.Second, PollInterval: time.Second, StepTimeout: time.Second},
	)
	w.Wake()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runBots(ctx, cfg, nil, w, nil, nil, logger, nil, notifier.New(nil)) }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("application exited during startup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("application did not start")
	}
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("application did not stop")
	}
}

func TestPlatformDialRejectsLoopback(t *testing.T) {
	conn, err := dialPublic(t.Context(), "tcp", "127.0.0.1:1")
	require.ErrorContains(t, err, "no reachable public platform address")
	require.Nil(t, conn)
}

func TestPlatformDialRejectsSharedAddress(t *testing.T) {
	for _, address := range []string{
		"100.100.100.200:1",
		"192.0.2.10:1",
		"198.51.100.7:1",
		"203.0.113.9:1",
		"240.1.2.3:1",
		"0.1.2.3:1",
		"192.0.0.9:1",
		"198.18.0.1:1",
		"[2001:db8::1]:1",
		"[64:ff9b::7f00:1]:1",
	} {
		conn, err := dialPublic(t.Context(), "tcp", address)
		require.ErrorContains(t, err, "no reachable public platform address", address)
		require.Nil(t, conn, address)
	}
}

func TestNonPublicAddressCoversSpecialPrefixBoundaries(t *testing.T) {
	for _, prefix := range specialPrefixes {
		require.True(t, nonPublicAddress(prefix.Addr()), "start of %s must be rejected", prefix)
		require.True(t, nonPublicAddress(lastPrefixAddr(prefix)), "end of %s must be rejected", prefix)
	}
}

// lastPrefixAddr возвращает последний адрес префикса: все хостовые биты установлены.
func lastPrefixAddr(prefix netip.Prefix) netip.Addr {
	b := prefix.Addr().AsSlice()
	for i := range b {
		fixed := prefix.Bits() - i*8
		switch {
		case fixed >= 8:
		case fixed <= 0:
			b[i] = 0xff
		default:
			b[i] |= byte(0xff >> fixed)
		}
	}
	if len(b) == 4 {
		return netip.AddrFrom4([4]byte(b))
	}
	return netip.AddrFrom16([16]byte(b))
}

func TestNonPublicAddressAllowsPublicAddresses(t *testing.T) {
	for _, address := range []string{
		"8.8.8.8",
		"1.1.1.1",
		"93.184.216.34",
		"100.128.0.1",
		"192.0.1.1",
		"192.0.3.1",
		"198.17.255.255",
		"198.20.0.1",
		"203.0.114.1",
		"2001:1::",
		"2001:30::",
		"64:ff9b:2::",
		"2606:4700:4700::1111",
		"2a00:1450:4001:81b::200e",
	} {
		require.False(t, nonPublicAddress(netip.MustParseAddr(address)), "%s must pass", address)
	}
}

func TestNotifierWiring(t *testing.T) {
	tgCalls := make(chan string, 4)
	tgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tgCalls <- r.FormValue("chat_id") + ":" + r.FormValue("text")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer tgSrv.Close()
	vkCalls := make(chan string, 4)
	vkSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vkCalls <- r.FormValue("peer_id") + ":" + r.FormValue("message")
		_, _ = io.WriteString(w, `{"response":1}`)
	}))
	defer vkSrv.Close()
	tgBot := telegram.New(nil, telegram.Options{
		Token: "tg", BaseURL: tgSrv.URL, Client: tgSrv.Client(), CommandTimeout: time.Second,
	})
	vkBot := vk.New(nil, vk.Options{
		Token: "vk", BaseURL: vkSrv.URL, Client: vkSrv.Client(), CommandTimeout: time.Second,
	})
	tgUser := domain.User{ID: 1, Platform: domain.PlatformTelegram, ExternalID: "100"}
	vkUser := domain.User{ID: 2, Platform: domain.PlatformVK, ExternalID: "200"}
	started := usecase.NotifyEvent{Kind: usecase.NotifyStarted, MeetingID: 7}

	n := notifier.New(nil)
	n.Notify(t.Context(), tgUser, started)
	select {
	case call := <-tgCalls:
		t.Fatalf("notification before registration must be skipped, got %q", call)
	default:
	}

	registerSenders(n, tgBot, vkBot)
	n.Notify(t.Context(), tgUser, started)
	require.Equal(t, "100:Встреча #7 взята в обработку", <-tgCalls)
	n.Notify(t.Context(), vkUser, usecase.NotifyEvent{
		Kind: usecase.NotifyFailed, MeetingID: 7, Reason: "provider_unavailable",
	})
	vkCall := <-vkCalls
	require.True(t, strings.HasPrefix(vkCall, "200:Встреча #7 не обработана"), "unexpected VK notification %q", vkCall)
	require.Contains(t, vkCall, "Повторить: retry 7")

	disabled := notifier.New(nil)
	registerSenders(disabled, nil, nil)
	disabled.Notify(t.Context(), tgUser, started)
	disabled.Notify(t.Context(), vkUser, started)
	select {
	case call := <-tgCalls:
		t.Fatalf("disabled transport must not be registered, got %q", call)
	case call := <-vkCalls:
		t.Fatalf("disabled transport must not be registered, got %q", call)
	default:
	}
}

func TestVKCallbackAcknowledgementWriteBudget(t *testing.T) {
	const commandTimeout = 200 * time.Millisecond
	cfg := config.Bots{VKSecret: "local", VKConfirmation: "confirmed", CommandTimeout: commandTimeout}
	server, _ := vkServer(t.Context(), cfg, nil, slog.New(slog.DiscardHandler))
	callback := server.Handler
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timer := time.NewTimer(commandTimeout + commandTimeout/2)
		defer timer.Stop()
		select {
		case <-timer.C:
			callback.ServeHTTP(w, r)
		case <-r.Context().Done():
		}
	})
	fixture := httptest.NewUnstartedServer(server.Handler)
	fixture.Config = server
	fixture.Start()
	defer fixture.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, fixture.URL+"/vk/callback",
		strings.NewReader(`{"type":"confirmation","secret":"local"}`))
	require.NoError(t, err)
	response, err := fixture.Client().Do(req)
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "confirmed", string(body))
}
