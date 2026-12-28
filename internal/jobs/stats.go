package jobs

import "time"

// Percentiles are in milliseconds; all zero when there are no samples.
type Percentiles struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

// Bucket counts jobs that finished in one interval.
type Bucket struct {
	Time      time.Time `json:"time"`
	Succeeded int       `json:"succeeded"`
	Failed    int       `json:"failed"` // failed or dead-lettered
}

// Stats is a snapshot of the queue.
type Stats struct {
	Counts               map[Status]int `json:"counts"`
	OldestWaitingSeconds float64        `json:"oldest_waiting_seconds"`
	BucketSeconds        int            `json:"bucket_seconds"`
	Throughput           []Bucket       `json:"throughput"`
	// Latencies cover at most the last 10,000 jobs finished in the window.
	ExecutionMS Percentiles `json:"execution_ms"`
	WaitMS      Percentiles `json:"wait_ms"`
}
