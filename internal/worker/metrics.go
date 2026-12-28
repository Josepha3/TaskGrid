package worker

import (
	"github.com/Josepha3/TaskGrid/internal/metrics"
)

// Metrics are the worker's Prometheus series. A nil *Metrics records nothing.
type Metrics struct {
	finished, failures, execution, wait, recovered, claimErrors, slots, active *metrics.Family
}

// NewMetrics registers the worker series.
func NewMetrics(r *metrics.Registry) *Metrics {
	return &Metrics{
		finished:    r.Counter("taskgrid_worker_jobs_finished_total", "Attempts by resulting job status.", "type", "status"),
		failures:    r.Counter("taskgrid_worker_failures_total", "Failed attempts by kind.", "kind"),
		execution:   r.Histogram("taskgrid_job_execution_seconds", "Handler run time.", metrics.DefaultBuckets, "type"),
		wait:        r.Histogram("taskgrid_job_queue_wait_seconds", "Time from being due to being claimed.", metrics.DefaultBuckets),
		recovered:   r.Counter("taskgrid_jobs_recovered_total", "Expired leases recovered by this worker."),
		claimErrors: r.Counter("taskgrid_worker_claim_errors_total", "Claims that failed."),
		slots:       r.Gauge("taskgrid_worker_slots", "Configured slots."),
		active:      r.Gauge("taskgrid_worker_active_jobs", "Slots running a job."),
	}
}
