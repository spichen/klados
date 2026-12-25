package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	reconcileErrorsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "klados_reconcile_errors_total",
			Help: "Total number of PreviewEnvironment reconciliation errors by reason.",
		},
		[]string{"reason"},
	)

	provisionDurationSeconds = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "klados_provision_duration_seconds",
			Help:    "Time from PreviewEnvironment creation (or spec update) until reaching Ready phase.",
			Buckets: []float64{5, 10, 20, 30, 60, 120, 180, 300, 600},
		},
	)

	previewPhaseTransitionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "klados_preview_phase_transitions_total",
			Help: "Total number of PreviewEnvironment phase transitions.",
		},
		[]string{"namespace", "phase"},
	)
)

func init() {
	metrics.Registry.MustRegister(
		reconcileErrorsTotal,
		provisionDurationSeconds,
		previewPhaseTransitionsTotal,
	)
}
