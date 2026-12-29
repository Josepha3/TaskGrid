package jobs

import "time"

// WorkerInfo is what a worker process reports about itself.
type WorkerInfo struct {
	ID          string    `json:"id"`
	Concurrency int       `json:"concurrency"`
	ActiveJobs  int       `json:"active_jobs"`
	JobTypes    []string  `json:"job_types"`
	Draining    bool      `json:"-"`
	Status      string    `json:"status"` // active, draining or lost
	StartedAt   time.Time `json:"started_at"`
	LastSeenAt  time.Time `json:"last_seen_at"`
}
