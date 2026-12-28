import { useState } from "react";
import type { Bucket } from "./api";
import { clock, count, duration } from "./format";

const W = 600;
const H = 190;
const LEFT = 52;
const BOTTOM = 22;
const TOP = 8;

function niceMax(v: number): number {
  if (v <= 4) return 4;
  const p = 10 ** Math.floor(Math.log10(v));
  return [1, 2, 4, 8, 10].map((m) => m * p).find((m) => m >= v) ?? 10 * p;
}

interface Series {
  key: "succeeded" | "failed" | "p50_ms" | "p95_ms";
  name: string;
  color: string;
}

interface Props {
  title: string;
  buckets: Bucket[];
  series: [Series, Series];
  kind: "bars" | "lines";
  format: (n: number) => string;
}

function Chart({ title, buckets, series, kind, format }: Props) {
  const [hover, setHover] = useState<number | null>(null);
  const [a, b] = series;
  const max = niceMax(
    Math.max(0, ...buckets.map((x) => (kind === "bars" ? x[a.key] + x[b.key] : Math.max(x[a.key], x[b.key])))),
  );
  const step = (W - LEFT) / Math.max(buckets.length, 1);
  const y = (v: number) => TOP + (H - TOP - BOTTOM) * (1 - v / max);
  const x = (i: number) => LEFT + step * i + step / 2;
  const at = hover === null ? undefined : buckets[hover];

  // Intervals with no finished jobs have no latency, so the line breaks there.
  const path = (key: Series["key"]) => {
    let pen = false;
    return buckets
      .map((bk, i) => {
        if (bk.succeeded + bk.failed === 0) {
          pen = false;
          return "";
        }
        const cmd = `${pen ? "L" : "M"}${x(i)},${y(bk[key])}`;
        pen = true;
        return cmd;
      })
      .join("");
  };

  return (
    <figure className="chart">
      <figcaption>
        <h2>{title}</h2>
        <ul className="legend">
          {series.map((s) => (
            <li key={s.key}>
              <span className="swatch" style={{ background: s.color }} />
              {s.name}
            </li>
          ))}
        </ul>
      </figcaption>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        role="img"
        aria-label={`${title} over the last five minutes`}
        onPointerLeave={() => setHover(null)}
      >
        {[0, 0.5, 1].map((f) => (
          <g key={f}>
            <line className="grid" x1={LEFT} x2={W} y1={y(max * f)} y2={y(max * f)} />
            <text x={LEFT - 6} y={y(max * f) + 4} textAnchor="end">
              {format(max * f)}
            </text>
          </g>
        ))}
        {kind === "bars" &&
          buckets.map((bk, i) => {
            const w = Math.max(step - 3, 2);
            return (
              <g key={bk.time}>
                {bk[a.key] > 0 && (
                  <rect x={x(i) - w / 2} width={w} y={y(bk[a.key])} height={y(0) - y(bk[a.key])} fill={a.color} />
                )}
                {bk[b.key] > 0 && (
                  <rect
                    x={x(i) - w / 2}
                    width={w}
                    y={y(bk[a.key] + bk[b.key])}
                    height={Math.max(y(0) - y(bk[b.key]) - 2, 1)}
                    fill={b.color}
                  />
                )}
              </g>
            );
          })}
        {kind === "lines" &&
          series.map((s) => (
            <g key={s.key}>
              <path d={path(s.key)} fill="none" stroke={s.color} strokeWidth="2" strokeLinejoin="round" />
              {buckets.map((bk, i) =>
                bk.succeeded + bk.failed > 0 ? <circle key={bk.time} cx={x(i)} cy={y(bk[s.key])} r="2.5" fill={s.color} /> : null,
              )}
            </g>
          ))}
        {hover !== null && <line className="crosshair" x1={x(hover)} x2={x(hover)} y1={TOP} y2={y(0)} />}
        {buckets.map((bk, i) => (
          <rect key={bk.time} x={LEFT + step * i} y="0" width={step} height={H - BOTTOM} fill="transparent" onPointerEnter={() => setHover(i)} />
        ))}
        {buckets.length > 0 && (
          <g>
            <text x={LEFT} y={H - 6}>
              {clock(buckets[0]!.time)}
            </text>
            <text x={W} y={H - 6} textAnchor="end">
              now
            </text>
          </g>
        )}
      </svg>
      <p className="readout" aria-live="off">
        {at
          ? `${clock(at.time)}: ${series.map((s) => `${s.name.toLowerCase()} ${format(at[s.key])}`).join(", ")}`
          : "Point at the chart to read a 10-second interval."}
      </p>
      <details>
        <summary>Show as table</summary>
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th scope="col">Time</th>
                {series.map((s) => (
                  <th scope="col" key={s.key}>
                    {s.name}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {buckets.map((bk) => (
                <tr key={bk.time}>
                  <td>{clock(bk.time)}</td>
                  {series.map((s) => (
                    <td key={s.key}>{format(bk[s.key])}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </figure>
  );
}

export const Throughput = ({ buckets }: { buckets: Bucket[] }) => (
  <Chart
    title="Jobs finished"
    buckets={buckets}
    kind="bars"
    format={(n) => count(Math.round(n))}
    series={[
      { key: "succeeded", name: "Succeeded", color: "var(--series-1)" },
      { key: "failed", name: "Failed", color: "var(--bad)" },
    ]}
  />
);

export const Latency = ({ buckets }: { buckets: Bucket[] }) => (
  <Chart
    title="Execution time"
    buckets={buckets}
    kind="lines"
    format={duration}
    series={[
      { key: "p50_ms", name: "Median", color: "var(--series-1)" },
      { key: "p95_ms", name: "95th percentile", color: "var(--series-2)" },
    ]}
  />
);
