package metrics_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/domain"
	"keepquick/internal/infra/metrics"
)

func TestMetricSchema(t *testing.T) {
	m := metrics.New()
	m.WorkerBusy(1)
	m.StepFinished("summarize", 2*time.Second)
	m.JobFinished("failed")
	_, err := m.Speech(provider{}, "mock", nil).Submit(t.Context(), domain.AudioRef{})
	require.NoError(t, err)
	families, err := m.Registry.Gather()
	require.NoError(t, err)
	require.Len(t, families, 6)
	types := map[string]string{
		"keepquick_jobs": "GAUGE", "keepquick_queue_oldest_seconds": "GAUGE",
		"keepquick_workers_busy": "GAUGE", "keepquick_files_processed_total": "COUNTER",
		"keepquick_job_step_duration_seconds": "HISTOGRAM", "keepquick_provider_requests_total": "COUNTER",
	}
	labels := map[string][]string{
		"keepquick_jobs": {"status"}, "keepquick_queue_oldest_seconds": {}, "keepquick_workers_busy": {},
		"keepquick_files_processed_total": {"result"}, "keepquick_job_step_duration_seconds": {"step"},
		"keepquick_provider_requests_total": {"client", "provider", "result"},
	}
	for _, family := range families {
		require.Equal(t, types[family.GetName()], family.GetType().String())
		for _, metric := range family.GetMetric() {
			var names []string
			for _, label := range metric.GetLabel() {
				names = append(names, label.GetName())
			}
			require.ElementsMatch(t, labels[family.GetName()], names)
			if family.GetName() == "keepquick_job_step_duration_seconds" {
				require.Equal(t, uint64(1), metric.GetHistogram().GetSampleCount())
				require.InDelta(t, 2, metric.GetHistogram().GetSampleSum(), 0.001)
			}
		}
	}
}
