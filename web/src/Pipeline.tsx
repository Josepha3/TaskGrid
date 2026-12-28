import { type Stats, type Status, STATUS_NAMES, type Worker } from "./api";
import { count, duration } from "./format";

interface Props {
  stats: Stats;
  workers: Worker[];
  selected: Status | "";
  onSelect: (s: Status | "") => void;
}

// The job lifecycle drawn as it works, with live counts. Each stage filters the
// job list.
export function Pipeline({ stats, workers, selected, onSelect }: Props) {
  const live = workers.filter((w) => w.status !== "lost");
  const slots = live.reduce((n, w) => n + w.concurrency, 0);
  const busy = live.reduce((n, w) => n + w.active_jobs, 0);

  const stage = (status: Status, note?: string) => (
    <button
      type="button"
      className={`stage stage-${status}`}
      aria-pressed={selected === status}
      onClick={() => onSelect(selected === status ? "" : status)}
    >
      <span className="stage-name">{STATUS_NAMES[status]}</span>
      <span className="stage-count" data-testid={`count-${status}`}>
        {count(stats.counts[status])}
      </span>
      {note && <span className="stage-note">{note}</span>}
    </button>
  );

  return (
    <nav className="pipeline" aria-label="Job lifecycle">
      <div className="lane">
        {stage(
          "queued",
          stats.oldest_waiting_seconds >= 1
            ? `oldest ${duration(stats.oldest_waiting_seconds * 1000)}`
            : "no backlog",
        )}
        <span className="pipe" aria-hidden="true" />
        {stage("running", slots ? `${busy} of ${slots} slots busy` : "no workers connected")}
        <span className="pipe" aria-hidden="true" />
        {stage("succeeded")}
      </div>
      <div className="lane lane-side">
        {stage("retrying", "waiting to run again")}
        {stage("failed", "will not retry")}
        {stage("dead_lettered", "attempts used up")}
        {stage("cancelled")}
      </div>
    </nav>
  );
}
