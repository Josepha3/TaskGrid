import { useCallback, useEffect, useState } from "react";
import { api, ApiError } from "./api";

export interface Polled<T> {
  data: T | null;
  error: ApiError | Error | null;
  refresh: () => void;
}

// Fetches path now and every interval. Data from an earlier path is never shown.
export function usePolled<T>(path: string, interval = 2000): Polled<T> {
  const [state, setState] = useState<{ path: string; data: T | null; error: Error | null }>({
    path,
    data: null,
    error: null,
  });
  const [tick, setTick] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    let timer = 0;
    const load = async () => {
      try {
        const data = await api<T>(path, { signal: controller.signal });
        setState({ path, data, error: null });
      } catch (error) {
        if (controller.signal.aborted) return;
        setState((s) => ({ path, data: s.path === path ? s.data : null, error: error as Error }));
      }
      if (!controller.signal.aborted) timer = window.setTimeout(load, interval);
    };
    void load();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [path, interval, tick]);

  const refresh = useCallback(() => setTick((t) => t + 1), []);
  const current = state.path === path;
  return { data: current ? state.data : null, error: current ? state.error : null, refresh };
}
