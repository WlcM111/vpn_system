import { createContext, type ReactNode, use, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { type ApiError, api, asApiError } from "../lib/api.ts";
import type { Me } from "../lib/types.ts";

/**
 * Кто вошёл и какой у него доступ. Данные перечитываются при возвращении на
 * вкладку: за это время человек мог что-то сделать в боте.
 */
interface Session {
  /** undefined — ещё не загружено. */
  me: Me | undefined;
  error: ApiError | null;
  refresh: () => Promise<Me | undefined>;
}

const SessionContext = createContext<Session | null>(null);

export function SessionProvider({ children }: { children: ReactNode }) {
  const [me, setMe] = useState<Me>();
  const [error, setError] = useState<ApiError | null>(null);
  const loadedAt = useRef(0);

  const refresh = useCallback(async () => {
    try {
      const next = await api<Me>("me");
      loadedAt.current = Date.now();
      setMe(next);
      setError(null);
      return next;
    } catch (e) {
      setError(asApiError(e));
      return undefined;
    }
  }, []);

  useEffect(() => {
    void refresh();
    const back = () => {
      if (document.visibilityState === "visible" && Date.now() - loadedAt.current > 15_000) void refresh();
    };
    document.addEventListener("visibilitychange", back);
    return () => document.removeEventListener("visibilitychange", back);
  }, [refresh]);

  const value = useMemo(() => ({ me, error, refresh }), [me, error, refresh]);
  return <SessionContext value={value}>{children}</SessionContext>;
}

export function useSession(): Session {
  const session = use(SessionContext);
  if (!session) throw new Error("session is missing");
  return session;
}

/** Данные вошедшего пользователя. Экраны кабинета показываются только с ними. */
export function useSignedIn(): Extract<Me, { signed_in: true }> & { refresh: Session["refresh"] } {
  const { me, refresh } = useSession();
  if (!me?.signed_in) throw new Error("not signed in");
  return { ...me, refresh };
}
