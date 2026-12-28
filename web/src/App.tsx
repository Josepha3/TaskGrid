import { type FormEvent, useEffect, useState } from "react";
import { api, ApiError, setToken, type Stats, type Status, type Worker } from "./api";
import { Latency, Throughput } from "./Charts";
import { JobDetail, NewJob } from "./Dialogs";
import { count, duration } from "./format";
import { usePolled } from "./hooks";
import { Jobs } from "./Jobs";
import { Pipeline } from "./Pipeline";

export function App() {
  const stats = usePolled<Stats>("/api/v1/stats");
  const workers = usePolled<{ workers: Worker[] }>("/api/v1/workers");
  const info = usePolled<{ demo_enabled: boolean }>("/api/v1/info", 30000);
  const [status, setStatus] = useState<Status | "">("");
  const [open, setOpen] = useState("");
  const [adding, setAdding] = useState(false);
  const [notice, setNotice] = useState("");

  useEffect(() => {
    if (!notice) return;
    const t = window.setTimeout(() => setNotice(""), 5000);
    return () => window.clearTimeout(t);
  }, [notice]);

  const unauthorized = stats.error instanceof ApiError && stats.error.status === 401;
  if (unauthorized) {
    const signIn = (e: FormEvent<HTMLFormElement>) => {
      e.preventDefault();
      setToken(String(new FormData(e.currentTarget).get("token")));
      stats.refresh();
      workers.refresh();
      info.refresh();
    };
    return (
      <main className="signin">
        <h1>TaskGrid</h1>
        <form onSubmit={signIn}>
          <label>
            API token
            <input name="token" type="password" required autoFocus />
          </label>
          <button className="primary" type="submit">
            Connect
          </button>
        </form>
      </main>
    );
  }

  const list = workers.data?.workers ?? [];
  const runDemo = async () => {
    try {
      const { created } = await api<{ created: number }>("/api/v1/demo?count=60", { method: "POST" });
      setNotice(`Added ${created} synthetic jobs.`);
      stats.refresh();
    } catch (e) {
      setNotice((e as Error).message);
    }
  };

  return (
    <main>
      <header className="top">
        <h1>TaskGrid</h1>
        <p className={stats.error ? "health down" : "health"} role="status">
          {stats.error ? `Not updating: ${stats.error.message}` : stats.data ? "Live, updates every 2 seconds" : "Connecting"}
        </p>
        <div className="actions">
          {info.data?.demo_enabled && (
            <button type="button" onClick={runDemo}>
              Run demo workload
            </button>
          )}
          <button type="button" className="primary" onClick={() => setAdding(true)}>
            Add job
          </button>
        </div>
      </header>
      {info.data?.demo_enabled && <p className="demo-note">Demo mode is on. Demo jobs are synthetic.</p>}

      {stats.data && (
        <>
          <Pipeline stats={stats.data} workers={list} selected={status} onSelect={setStatus} />
          <div className="charts">
            <Throughput buckets={stats.data.throughput} />
            <Latency buckets={stats.data.throughput} />
          </div>
          <p className="summary">
            Last five minutes: execution median {duration(stats.data.execution_ms.p50)}, p95 {duration(stats.data.execution_ms.p95)},
            p99 {duration(stats.data.execution_ms.p99)}. Queue wait p95 {duration(stats.data.wait_ms.p95)}.
          </p>
        </>
      )}

      <div className="lower">
        <Jobs status={status} onStatus={setStatus} onOpen={setOpen} onNotice={setNotice} />
        <section className="workers" aria-labelledby="workers-title">
          <h2 id="workers-title">Workers</h2>
          {workers.data && list.length === 0 && <p className="empty">No workers are connected. Start one to process jobs.</p>}
          <ul>
            {list.map((w) => (
              <li key={w.id}>
                <span className="mono">{w.id}</span>
                <span className={`badge badge-worker-${w.status}`}>{w.status}</span>
                <span className="slots" role="img" aria-label={`${w.active_jobs} of ${w.concurrency} slots busy`}>
                  {Array.from({ length: Math.min(w.concurrency, 64) }, (_, i) => (
                    <span key={i} className={i < w.active_jobs && w.status !== "lost" ? "slot busy" : "slot"} />
                  ))}
                </span>
                <span className="muted">
                  {count(w.active_jobs)} of {count(w.concurrency)} busy
                </span>
              </li>
            ))}
          </ul>
        </section>
      </div>

      {open && <JobDetail key={open} id={open} onClose={() => setOpen("")} onNotice={setNotice} />}
      {adding && (
        <NewJob
          onClose={() => setAdding(false)}
          onCreated={(id) => {
            setAdding(false);
            setNotice("Job added.");
            setOpen(id);
          }}
        />
      )}
      <div className="toast" role="status" aria-live="polite">
        {notice}
      </div>
    </main>
  );
}
