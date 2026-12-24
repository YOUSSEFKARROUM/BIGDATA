import { useEffect, useState } from "react";

interface Envelope<Data, Meta> {
  success: boolean;
  data: Data | null;
  error: string | null;
  meta: Meta | null;
}

export interface Polled<Data, Meta> {
  data: Data | null;
  meta: Meta | null;
  error: string | null;
}

const NO_ANSWER = "Le serveur ne répond pas.";

export async function fetchEnvelope<Data, Meta = null>(url: string, signal: AbortSignal): Promise<{ data: Data; meta: Meta | null }> {
  const response = await fetch(url, { signal });
  const body = (await response.json().catch(() => null)) as Envelope<Data, Meta> | null;
  if (!response.ok || !body?.success || !body.data) throw new Error(body?.error ?? NO_ANSWER);
  return { data: body.data, meta: body.meta ?? null };
}

/** Relit une adresse à intervalle fixe. En cas d'erreur, garde les dernières données connues. */
export function usePolling<Data, Meta>(url: string, everyMs: number): Polled<Data, Meta> {
  const [state, setState] = useState<Polled<Data, Meta>>({ data: null, meta: null, error: null });

  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const refresh = async () => {
      try {
        const next = await fetchEnvelope<Data, Meta>(url, controller.signal);
        if (!controller.signal.aborted) setState({ ...next, error: null });
      } catch (error) {
        if (controller.signal.aborted) return;
        const message = error instanceof Error && !(error instanceof TypeError) ? error.message : NO_ANSWER;
        setState((previous) => ({ ...previous, error: message }));
      }
      if (!controller.signal.aborted) timer = setTimeout(refresh, everyMs);
    };
    void refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [url, everyMs]);

  return state;
}
