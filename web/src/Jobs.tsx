import { useState } from "react";
import { api, type Job, type Status, STATUS_NAMES, STATUSES } from "./api";
import { clock, count } from "./format";
import { usePolled } from "./hooks";

interface Props {
  status: Status | "";
  onStatus: (s: Status | "") => void;
  onOpen: (id: string) => void;
  onNotice: (message: string) => void;
}

export function Jobs({ status, onStatus, onOpen, onNotice }: Props) {
  const [page, setPage] = useState<{ status: Status | ""; cursor: string }>({ status, cursor: "" });
  const cursor = page.status === status ? page.cursor : "";
  const query = new URLSearchParams({ limit: "20" });
  if (status) query.set("status", status);
  if (cursor) query.set("cursor", cursor);
  const { data, error, refresh } = usePolled<{ jobs: Job[]; next_cursor: string | null }>(`/api/v1/jobs?${query}`);

  const retryAll = async () => {
    try {
      const { requeued } = await api<{ requeued: number }>("/api/v1/dead-letters/retry", { method: "POST" });
      onNotice(`Requeued ${count(requeued)} dead-lettered jobs.`);
      refresh();
    } catch (e) {
      onNotice((e as Error).message);
    }
  };

  return (
    <section className="jobs" aria-labelledby="jobs-title">
      <header>
        <h2 id="jobs-title">Jobs</h2>
        <label>
          Status
          <select value={status} onChange={(e) => onStatus(e.target.value as Status | "")}>
            <option value="">All</option>
            {STATUSES.map((s) => (
              <option key={s} value={s}>
                {STATUS_NAMES[s]}
              </option>
            ))}
          </select>
        </label>
        {status === "dead_lettered" && !!data?.jobs.length && (
          <button type="button" onClick={retryAll}>
            Retry all dead-lettered
          </button>
        )}
      </header>
      {error && <p className="error">Could not load jobs: {error.message}</p>}
      {data && data.jobs.length === 0 && (
        <p className="empty">No jobs{status ? ` with status "${STATUS_NAMES[status]}"` : " yet. Add one to see it run"}.</p>
      )}
      {!!data?.jobs.length && (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th scope="col">Job</th>
                <th scope="col">Type</th>
                <th scope="col">Status</th>
                <th scope="col">Priority</th>
                <th scope="col">Attempts</th>
                <th scope="col">Created</th>
              </tr>
            </thead>
            <tbody>
              {data.jobs.map((j) => (
                <tr key={j.id}>
                  <td>
                    <button type="button" className="link mono" onClick={() => onOpen(j.id)}>
                      {j.id.slice(0, 8)}
                    </button>
                  </td>
                  <td>{j.type}</td>
                  <td>
                    <span className={`badge badge-${j.status}`}>{STATUS_NAMES[j.status]}</span>
                  </td>
                  <td>{j.priority}</td>
                  <td>
                    {j.attempt_count} of {j.max_attempts}
                  </td>
                  <td>{clock(j.created_at)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <footer>
        {cursor && (
          <button type="button" onClick={() => setPage({ status, cursor: "" })}>
            Newest jobs
          </button>
        )}
        {data?.next_cursor && (
          <button type="button" onClick={() => setPage({ status, cursor: data.next_cursor! })}>
            Older jobs
          </button>
        )}
      </footer>
    </section>
  );
}
