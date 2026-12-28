package storage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// Beat registers or refreshes a worker. It is considered lost when ttl passes
// without another beat.
func (s *Store) Beat(ctx context.Context, w jobs.WorkerInfo, ttl time.Duration) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO workers (id, concurrency, active_jobs, job_types, draining, expires_at)
		VALUES ($1, $2, $3, $4, $5, now() + make_interval(secs => $6::float8))
		ON CONFLICT (id) DO UPDATE SET active_jobs = EXCLUDED.active_jobs,
			draining = EXCLUDED.draining, last_seen_at = now(), expires_at = EXCLUDED.expires_at`,
		w.ID, w.Concurrency, w.ActiveJobs, w.JobTypes, w.Draining, ttl.Seconds())
	if err != nil {
		return classify(err)
	}
	return nil
}

// Deregister removes a worker that stopped cleanly.
func (s *Store) Deregister(ctx context.Context, id string) error {
	if _, err := s.pool.Exec(ctx, "DELETE FROM workers WHERE id = $1", id); err != nil {
		return classify(err)
	}
	return nil
}

// Workers lists registered workers, at most 500.
func (s *Store) Workers(ctx context.Context) ([]jobs.WorkerInfo, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, concurrency, active_jobs, job_types, draining,
			CASE WHEN expires_at < now() THEN 'lost' WHEN draining THEN 'draining' ELSE 'active' END,
			started_at, last_seen_at
		FROM workers ORDER BY started_at, id LIMIT 500`)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[jobs.WorkerInfo])
	if err != nil {
		return nil, classify(err)
	}
	return out, nil
}
