import { useCallback, useState } from "react";

const KEY = "darkfleet.signaux-lus";

function stored(): ReadonlySet<string> {
  try {
    const value: unknown = JSON.parse(localStorage.getItem(KEY) ?? "[]");
    return new Set(Array.isArray(value) ? value.filter((id): id is string => typeof id === "string") : []);
  } catch {
    return new Set();                       // stockage bloqué ou abîmé : tout redevient « à voir »
  }
}

/** Signaux déjà ouverts dans ce navigateur. */
export function useReadSignals(): [ReadonlySet<string>, (id: string) => void] {
  const [read, setRead] = useState(stored);
  const markRead = useCallback((id: string) => {
    setRead((previous) => {
      const next = new Set([...previous, id]);
      try {
        localStorage.setItem(KEY, JSON.stringify([...next]));
      } catch {
        // Navigation privée : l'état reste valable jusqu'à la fermeture de la page.
      }
      return next;
    });
  }, []);
  return [read, markRead];
}
