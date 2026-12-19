//go:build integration

package e2e_test

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestTwoInstancesMigrateOnStart(t *testing.T) {
	connStr := startMigrateTestServer(t)
	bin := filepath.Join(t.TempDir(), "keepquick")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.Command("go", "build", "-o", bin, "./cmd/keepquick")
	build.Dir = "../.."
	output, err := build.CombinedOutput()
	require.NoError(t, err, string(output))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const instances = 2
	opsPorts := make([]int, instances)
	procs := make([]*exec.Cmd, instances)
	for i := range instances {
		opsPorts[i] = freeMigratePort(t)
		cmd := exec.CommandContext(ctx, bin)
		cmd.Env = append(os.Environ(), instanceEnv(t, connStr, opsPorts[i])...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		require.NoError(t, cmd.Start())
		procs[i] = cmd
	}
	t.Cleanup(func() {
		cancel()
		for _, proc := range procs {
			_ = proc.Wait()
		}
	})

	for i := range instances {
		opsURL := fmt.Sprintf("http://127.0.0.1:%d/readyz", opsPorts[i])
		require.Eventually(t, func() bool {
			req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, opsURL, nil)
			if reqErr != nil {
				return false
			}
			resp, doErr := http.DefaultClient.Do(req)
			if doErr != nil {
				return false
			}
			defer resp.Body.Close()
			return resp.StatusCode == http.StatusOK
		}, 30*time.Second, 100*time.Millisecond, "instance %d did not become ready", i)
	}

	db, err := sql.Open("pgx", connStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	var rows, version int64
	require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*), max(version_id) FROM goose_db_version`).
		Scan(&rows, &version))
	require.Equal(t, int64(6), rows)
	require.Equal(t, int64(5), version)
}

func instanceEnv(t *testing.T, connStr string, opsPort int) []string {
	t.Helper()
	return []string{
		"TELEGRAM_ENABLED=false",
		"VK_ENABLED=true",
		"VK_GROUP_TOKEN=vk-token",
		"VK_CALLBACK_SECRET=vk-secret",
		"VK_CONFIRMATION_CODE=vk-confirm",
		"HTTP_ADDR=127.0.0.1:" + strconv.Itoa(freeMigratePort(t)),
		"OPS_ADDR=127.0.0.1:" + strconv.Itoa(opsPort),
		"DATABASE_URL=" + connStr,
		"DB_QUERY_TIMEOUT=5s",
		"MIGRATE_ON_START=true",
		"SPEECH_PROVIDER=mock",
		"LLM_PROVIDER=mock",
		"FILESTORE_LOCAL_DIR=" + t.TempDir(),
		"WORKER_POLL_INTERVAL=100ms",
		"WORKER_LEASE=2s",
		"SHUTDOWN_TIMEOUT=3s",
		"RECOVERY_INTERVAL=1h",
		"QUEUE_STATS_INTERVAL=1h",
		"FILE_CLEANUP_POLL_INTERVAL=1h",
		"LOG_LEVEL=info",
	}
}

func freeMigratePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

func startMigrateTestServer(t *testing.T) string {
	t.Helper()
	container, err := tcpostgres.Run(t.Context(), "postgres:16-alpine",
		tcpostgres.WithDatabase("keepquick"),
		tcpostgres.WithUsername("keepquick"),
		tcpostgres.WithPassword("keepquick"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(container)) })
	connStr, err := container.ConnectionString(t.Context(), "sslmode=disable")
	require.NoError(t, err)
	return connStr
}
