export function duration(ms: number): string {
  if (ms === 0) return "0";
  if (ms < 1) return `${ms.toFixed(1)} ms`;
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  return `${Math.round(ms / 60_000)} min`;
}

export const count = (n: number) => n.toLocaleString("en-US");
export const clock = (iso: string) => new Date(iso).toLocaleTimeString([], { hour12: false });
