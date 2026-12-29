import { type FormEvent, type ReactNode, useEffect, useRef, useState } from "react";
import { api, type Failure, type Job, STATUS_NAMES } from "./api";
import { clock } from "./format";
import { usePolled } from "./hooks";

// A native modal dialog: focus is trapped and Escape closes it.
function Modal({ label, className, onClose, children }: { label: string; className?: string; onClose: () => void; children: ReactNode }) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const d = ref.current;
    if (d && !d.open) d.showModal();
  }, []);
  return (
    <dialog ref={ref} className={className} aria-label={label} onClose={onClose}>
      <header>
        <h2>{label}</h2>
        <button type="button" onClick={onClose}>
          Close
        </button>
      </header>
      {children}
    </dialog>
  );
}

export function JobDetail({ id, onClose }: { id: string; onClose: () => void }) {
  const [done, setDone] = useState("");
  const job = usePolled<Job>(`/api/v1/jobs/${id}`, 1500);
  const failures = usePolled<{ failures: Failure[] }>(`/api/v1/jobs/${id}/failures`, 1500);
  const [problem, setProblem] = useState("");
  const j = job.data;

  const act = async (action: "cancel" | "retry", message: string) => {
    setProblem("");
    setDone("");
    try {
      await api(`/api/v1/jobs/${id}/${action}`, { method: "POST" });
      setDone(message);
      job.refresh();
    } catch (e) {
      setProblem((e as Error).message);
    }
  };

  return (
    <Modal label={`Job ${id.slice(0, 8)}`} className="drawer" onClose={onClose}>
      {job.error && <p className="error">{job.error.message}</p>}
      {problem && <p className="error">{problem}</p>}
      <p role="status">{done}</p>
      {j && (
        <>
          <p>
            <span className={`badge badge-${j.status}`}>{STATUS_NAMES[j.status]}</span>
          </p>
          <div className="actions">
            {(j.status === "queued" || j.status === "retrying") && (
              <button type="button" onClick={() => act("cancel", "Job cancelled.")}>
                Cancel job
              </button>
            )}
            {(j.status === "failed" || j.status === "dead_lettered") && (
              <button type="button" className="primary" onClick={() => act("retry", "Job requeued.")}>
                Retry job
              </button>
            )}
          </div>
          <dl>
            <dt>ID</dt>
            <dd className="mono">{j.id}</dd>
            <dt>Type</dt>
            <dd>{j.type}</dd>
            <dt>Priority</dt>
            <dd>{j.priority}</dd>
            <dt>Attempts</dt>
            <dd>
              {j.attempt_count} of {j.max_attempts}
            </dd>
            <dt>Due</dt>
            <dd>{new Date(j.scheduled_at).toLocaleString()}</dd>
            <dt>Worker</dt>
            <dd className="mono">{j.worker_id ?? "not claimed"}</dd>
          </dl>
          <h3>Payload</h3>
          <pre>{JSON.stringify(j.payload, null, 2)}</pre>
          {j.result !== null && (
            <>
              <h3>Result</h3>
              <pre>{JSON.stringify(j.result, null, 2)}</pre>
            </>
          )}
          {!!failures.data?.failures.length && (
            <>
              <h3>Failed attempts</h3>
              <ol className="failures">
                {failures.data.failures.map((f, i) => (
                  <li key={i}>
                    <strong>
                      Attempt {f.attempt}, {f.kind.replace("_", " ")}
                    </strong>{" "}
                    at {clock(f.failed_at)}
                    <br />
                    {f.message}
                  </li>
                ))}
              </ol>
            </>
          )}
        </>
      )}
    </Modal>
  );
}

const TEMPLATES: Record<string, string> = {
  sleep: '{"duration_ms": 1500}',
  echo: '{"message": "hello"}',
  compute: '{"data": "hello", "iterations": 10000}',
  fail: '{"transient": true}',
};

export function NewJob({ onClose, onCreated }: { onClose: () => void; onCreated: (id: string) => void }) {
  const [type, setType] = useState("sleep");
  const [payload, setPayload] = useState(TEMPLATES.sleep!);
  const [problem, setProblem] = useState("");
  const [sending, setSending] = useState(false);
  // One key per form, so that pressing the button twice cannot add two jobs.
  const key = useRef(Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, "0")).join(""));

  // Kept with the key: a resent delayed job must have the same time.
  const due = useRef({ delay: 0, at: "" });

  const submit = async (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    setProblem("");
    const form = new FormData(e.currentTarget);
    let body: Record<string, unknown>;
    try {
      body = { type, payload: JSON.parse(payload) };
    } catch {
      setProblem("The payload is not valid JSON.");
      return;
    }
    body.priority = Number(form.get("priority"));
    body.max_attempts = Number(form.get("attempts"));
    const delay = Number(form.get("delay"));
    if (delay > 0) {
      if (due.current.delay !== delay) due.current = { delay, at: new Date(Date.now() + delay * 1000).toISOString() };
      body.scheduled_at = due.current.at;
    }
    setSending(true);
    try {
      const job = await api<Job>("/api/v1/jobs", {
        method: "POST",
        body: JSON.stringify(body),
        headers: { "Idempotency-Key": key.current },
      });
      onCreated(job.id);
    } catch (err) {
      setProblem((err as Error).message);
      setSending(false);
    }
  };

  return (
    <Modal label="Add job" onClose={onClose}>
      <form onSubmit={submit}>
        <label>
          Type
          <select
            value={type}
            onChange={(e) => {
              setType(e.target.value);
              setPayload(TEMPLATES[e.target.value]!);
            }}
          >
            {Object.keys(TEMPLATES).map((t) => (
              <option key={t}>{t}</option>
            ))}
          </select>
        </label>
        <label>
          Payload (JSON)
          <textarea rows={4} className="mono" value={payload} onChange={(e) => setPayload(e.target.value)} />
        </label>
        <div className="row">
          <label>
            Priority (0 to 10)
            <input name="priority" type="number" min="0" max="10" defaultValue="5" required />
          </label>
          <label>
            Max attempts
            <input name="attempts" type="number" min="1" max="10" defaultValue="3" required />
          </label>
          <label>
            Delay in seconds
            <input name="delay" type="number" min="0" max="86400" defaultValue="0" required />
          </label>
        </div>
        {problem && <p className="error">{problem}</p>}
        <button type="submit" className="primary" disabled={sending}>
          Add job
        </button>
      </form>
    </Modal>
  );
}
