package storage

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

const (
	statsBucketSeconds = 10
	statsBuckets       = 30
)

// Stats summarises the queue and the last five minutes of completions. It
// counts the whole table, so callers should cache it.
func (s *Store) Stats(ctx context.Context) (jobs.Stats, error) {
	out := jobs.Stats{Counts: map[jobs.Status]int{}, BucketSeconds: statsBucketSeconds}
	for _, st := range []jobs.Status{jobs.StatusQueued, jobs.StatusRunning, jobs.StatusRetrying,
		jobs.StatusSucceeded, jobs.StatusFailed, jobs.StatusDeadLettered, jobs.StatusCancelled} {
		out.Counts[st] = 0
	}

	rows, err := s.pool.Query(ctx, "SELECT status, count(*) FROM jobs GROUP BY status")
	if err != nil {
		return out, classify(err)
	}
	var status jobs.Status
	var n int
	if _, err := pgx.ForEachRow(rows, []any{&status, &n}, func() error { out.Counts[status] = n; return nil }); err != nil {
		return out, classify(err)
	}

	err = s.pool.QueryRow(ctx, `SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(scheduled_at)), 0)::float8
		FROM jobs WHERE status IN ('queued','retrying') AND scheduled_at <= now()`).Scan(&out.OldestWaitingSeconds)
	if err != nil {
		return out, classify(err)
	}

	rows, err = s.pool.Query(ctx, `
		WITH b AS (
			SELECT to_timestamp(floor(EXTRACT(EPOCH FROM now()) / $1) * $1 - i * $1) AS t
			FROM generate_series(0, $2 - 1) i
		)
		SELECT b.t,
			count(j.id) FILTER (WHERE j.status = 'succeeded'),
			count(j.id) FILTER (WHERE j.status IN ('failed','dead_lettered')),
			COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM j.completed_at - j.started_at)::float8 * 1000)
				FILTER (WHERE j.status IN ('succeeded','failed','dead_lettered') AND j.failure_kind IS DISTINCT FROM 'lease_expired'), 0),
			COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM j.completed_at - j.started_at)::float8 * 1000)
				FILTER (WHERE j.status IN ('succeeded','failed','dead_lettered') AND j.failure_kind IS DISTINCT FROM 'lease_expired'), 0)
		FROM b LEFT JOIN jobs j ON j.completed_at >= b.t AND j.completed_at < b.t + make_interval(secs => $1)
		GROUP BY b.t ORDER BY b.t`, statsBucketSeconds, statsBuckets)
	if err != nil {
		return out, classify(err)
	}
	out.Throughput, err = pgx.CollectRows(rows, pgx.RowToStructByPos[jobs.Bucket])
	if err != nil {
		return out, classify(err)
	}

	var exec, wait []float64
	err = s.pool.QueryRow(ctx, `
		SELECT
			percentile_cont(ARRAY[0.5,0.95,0.99]) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM completed_at - started_at)::float8 * 1000),
			percentile_cont(ARRAY[0.5,0.95,0.99]) WITHIN GROUP (ORDER BY GREATEST(EXTRACT(EPOCH FROM started_at - scheduled_at), 0)::float8 * 1000)
		FROM (SELECT started_at, completed_at, scheduled_at FROM jobs
			WHERE completed_at > now() - interval '5 minutes' AND started_at IS NOT NULL
				AND status IN ('succeeded','failed','dead_lettered') AND failure_kind IS DISTINCT FROM 'lease_expired'
			ORDER BY completed_at DESC LIMIT 10000) recent`).Scan(&exec, &wait)
	if err != nil {
		return out, classify(err)
	}
	percentiles := func(v []float64) (p jobs.Percentiles) {
		if len(v) == 3 {
			p = jobs.Percentiles{P50: v[0], P95: v[1], P99: v[2]}
		}
		return p
	}
	out.ExecutionMS, out.WaitMS = percentiles(exec), percentiles(wait)
	return out, nil
}
