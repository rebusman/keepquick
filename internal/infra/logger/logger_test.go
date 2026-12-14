package logger_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/infra/logger"
	"keepquick/internal/usecase"
)

func TestLogger(t *testing.T) {
	for _, level := range []string{"debug", "info", "warn", "error"} {
		var output bytes.Buffer
		log := logger.New(&output, level)
		ctx := usecase.WithLogAttrs(t.Context(), slog.Int64("job_id", 7))
		child := usecase.WithLogAttrs(ctx, slog.Int64("meeting_id", 9))
		attrs := usecase.LogAttrs(child)
		attrs[0] = slog.Int64("job_id", 0)
		require.Len(t, usecase.LogAttrs(ctx), 1)
		require.Equal(t, int64(7), usecase.LogAttrs(child)[0].Value.Int64())
		log.DebugContext(child, "debug event")
		if level != "debug" && output.Len() != 0 {
			t.Fatal("level filter failed")
		}
		output.Reset()
		log.With("component", "test").WithGroup("details").ErrorContext(child, "error event", "safe", true)
		var record map[string]any
		if err := json.Unmarshal(output.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		details, ok := record["details"].(map[string]any)
		if !ok || details["safe"] != true || record["job_id"] != float64(7) ||
			record["meeting_id"] != float64(9) || record["component"] != "test" {
			t.Fatalf("missing correlation: %s", output.String())
		}
	}
}

func TestCorrelationKeysAreUniqueAtRoot(t *testing.T) {
	var output bytes.Buffer
	log := logger.New(&output, "info").With("job_id", 1, "component", "base")
	ctx := usecase.WithLogAttrs(t.Context(), slog.Int64("job_id", 2))
	ctx = usecase.WithLogAttrs(ctx, slog.Int64("job_id", 3), slog.Int64("meeting_id", 4))
	log.InfoContext(ctx, "event", "job_id", 5, "component", "record")
	assertUniqueKeys(t, output.Bytes())
	var record map[string]any
	require.NoError(t, json.Unmarshal(output.Bytes(), &record))
	require.InDelta(t, 3, record["job_id"], 0)
	require.InDelta(t, 4, record["meeting_id"], 0)
	require.Equal(t, "record", record["component"])
}

func TestCorrelationGroupsAndBindings(t *testing.T) {
	var output bytes.Buffer
	base := logger.New(&output, "info").With("job_id", 1, "component", "base")
	grouped := base.WithGroup("details").With("phase", "before")
	ctx := usecase.WithLogAttrs(t.Context(), slog.Int64("job_id", 7))
	grouped.InfoContext(ctx, "event", "phase", "after", "job_id", 8,
		slog.Group("nested", "answer", 1), slog.Group("nested", "answer", 2, "safe", true))
	assertUniqueKeys(t, output.Bytes())
	var record map[string]any
	require.NoError(t, json.Unmarshal(output.Bytes(), &record))
	require.InDelta(t, 7, record["job_id"], 0)
	require.Equal(t, map[string]any{
		"phase": "after", "job_id": float64(8),
		"nested": map[string]any{"answer": float64(2), "safe": true},
	}, record["details"])
	output.Reset()
	base.InfoContext(t.Context(), "parent")
	require.NoError(t, json.Unmarshal(output.Bytes(), &record))
	require.NotContains(t, output.String(), "details")
}

func TestBindingsCaptureValuesAndInlineGroups(t *testing.T) {
	var output bytes.Buffer
	mutable := map[string]string{"value": "before"}
	attrs := []slog.Attr{slog.String("stable", "before")}
	log := logger.New(&output, "info").With(
		slog.Attr{}, slog.Any("metadata", mutable), slog.Attr{Key: "details", Value: slog.GroupValue(attrs...)})
	mutable["value"] = "after"
	attrs[0] = slog.String("stable", "after")
	log.WithGroup("").InfoContext(t.Context(), "event", slog.Group("", "inline", true), slog.Group("empty"))
	assertUniqueKeys(t, output.Bytes())
	var record map[string]any
	require.NoError(t, json.Unmarshal(output.Bytes(), &record))
	require.Equal(t, map[string]any{"value": "before"}, record["metadata"])
	require.Equal(t, map[string]any{"stable": "before"}, record["details"])
	require.Equal(t, true, record["inline"])
	require.NotContains(t, record, "empty")
	require.NotContains(t, record, "")
}

type mutableLogValue struct {
	value string
	calls int
}

func (v *mutableLogValue) LogValue() slog.Value {
	v.calls++
	return slog.StringValue(v.value)
}

func TestBindingsResolveLogValuerOnce(t *testing.T) {
	var output bytes.Buffer
	value := &mutableLogValue{value: "before"}
	log := logger.New(&output, "info").With("snapshot", value)
	value.value = "after"
	log.InfoContext(t.Context(), "first")
	log.InfoContext(t.Context(), "second")
	require.Equal(t, 1, value.calls)
	require.Equal(t, 2, bytes.Count(output.Bytes(), []byte(`"snapshot":"before"`)))
	require.NotContains(t, output.String(), "after")
}

func assertUniqueKeys(t *testing.T, data []byte) {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	assertUniqueValue(t, decoder)
}

func assertUniqueValue(t *testing.T, decoder *json.Decoder) {
	t.Helper()
	token, err := decoder.Token()
	require.NoError(t, err)
	delim, isDelimiter := token.(json.Delim)
	if !isDelimiter {
		return
	}
	seen := make(map[string]bool)
	for decoder.More() {
		if delim == '{' {
			key, keyErr := decoder.Token()
			require.NoError(t, keyErr)
			name, ok := key.(string)
			require.True(t, ok)
			require.False(t, seen[name], "duplicate JSON key %q", name)
			seen[name] = true
		}
		assertUniqueValue(t, decoder)
	}
	_, err = decoder.Token()
	require.NoError(t, err)
}
