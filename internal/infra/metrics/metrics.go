// Package metrics владеет реестром Prometheus и декораторами провайдеров.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// Metrics — реестр и шесть коллекторов метрик сервиса.
type Metrics struct {
	Registry  *prometheus.Registry
	jobs      *prometheus.GaugeVec
	oldest    prometheus.Gauge
	steps     *prometheus.HistogramVec
	files     *prometheus.CounterVec
	busy      prometheus.Gauge
	providers *prometheus.CounterVec
}

// New регистрирует все метрики сервиса, не меняя глобальный реестр.
func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		jobs: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{Name: "keepquick_jobs", Help: "Jobs by status."},
			[]string{"status"},
		),
		oldest: prometheus.NewGauge(
			prometheus.GaugeOpts{Name: "keepquick_queue_oldest_seconds", Help: "Age of the oldest unfinished job."},
		),
		steps: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "keepquick_job_step_duration_seconds", Help: "Duration of a processing step.",
			Buckets: []float64{0.1, 0.5, 1, 5, 15, 30, 60, 120, 300, 600},
		}, []string{"step"}),
		files: prometheus.NewCounterVec(
			prometheus.CounterOpts{Name: "keepquick_files_processed_total", Help: "Files finished by the worker."},
			[]string{"result"},
		),
		busy: prometheus.NewGauge(
			prometheus.GaugeOpts{Name: "keepquick_workers_busy", Help: "Workers currently processing jobs."},
		),
		providers: prometheus.NewCounterVec(
			prometheus.CounterOpts{Name: "keepquick_provider_requests_total", Help: "Provider calls by result."},
			[]string{"client", "provider", "result"},
		),
	}
	m.Registry.MustRegister(m.jobs, m.oldest, m.steps, m.files, m.busy, m.providers)
	m.SetQueue(usecase.QueueStats{})
	return m
}

// Handler отдаёт этот реестр.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// SetQueue заменяет все метрики очереди, включая отсутствующие статусы нулями.
func (m *Metrics) SetQueue(stats usecase.QueueStats) {
	for _, status := range []domain.JobStatus{domain.StatusCreated, domain.StatusProcessing, domain.StatusTranscribed,
		domain.StatusSummarized, domain.StatusCompleted, domain.StatusFailed} {
		m.jobs.WithLabelValues(string(status)).Set(float64(stats.ByStatus[status]))
	}
	m.oldest.Set(stats.OldestUnfinishedAge.Seconds())
}

// WorkerBusy изменяет текущее число занятых воркеров.
func (m *Metrics) WorkerBusy(delta int) { m.busy.Add(float64(delta)) }

// StepFinished фиксирует длительность шага обработки.
func (m *Metrics) StepFinished(step string, d time.Duration) {
	m.steps.WithLabelValues(step).Observe(d.Seconds())
}

// JobFinished считает завершённые задачи по результату.
func (m *Metrics) JobFinished(result string) { m.files.WithLabelValues(result).Inc() }
