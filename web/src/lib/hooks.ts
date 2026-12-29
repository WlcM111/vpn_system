import { useCallback, useEffect, useRef, useState } from "react";
import { type ApiError, api, asApiError } from "./api.ts";

/** Действие с состоянием «выполняется» и ошибкой. Повторный вызов, пока идёт первый, не выполняется. */
export function useAction<A extends unknown[]>(run: (...args: A) => Promise<void>) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<ApiError | null>(null);
  const active = useRef(false);
  const latest = useRef(run);
  latest.current = run;
  const act = useCallback(async (...args: A) => {
    if (active.current) return;
    active.current = true;
    setBusy(true);
    setError(null);
    try {
      await latest.current(...args);
    } catch (e) {
      setError(asApiError(e));
    } finally {
      active.current = false;
      setBusy(false);
    }
  }, []);
  return { act, busy, error, setError };
}

/** Загружает данные экрана. */
export function useLoad<T>(path: string) {
  const [data, setData] = useState<T>();
  const [error, setError] = useState<ApiError | null>(null);
  const [attempt, setAttempt] = useState(0);
  // biome-ignore lint/correctness/useExhaustiveDependencies: attempt перезапускает загрузку
  useEffect(() => {
    const stop = new AbortController();
    setError(null);
    api<T>(path, undefined, stop.signal).then(setData, (e: unknown) => {
      if (!stop.signal.aborted) setError(asApiError(e));
    });
    return () => stop.abort();
  }, [path, attempt]);
  return { data, error, reload: useCallback(() => setAttempt((n) => n + 1), []) };
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Ждёт, пока сервис выполнит команду. Возвращает false, если ответа долго нет. */
export async function commandDone(id: string): Promise<boolean> {
  for (let i = 0; i < 60; i++) {
    const state = await api<{ done: boolean }>(`commands/${id}`);
    if (state.done) return true;
    await sleep(i < 10 ? 400 : 1500);
  }
  return false;
}

/** Повторяет опрос, пока страница видна и колбэк не вернёт true. */
export function usePolling(poll: () => Promise<boolean>, interval: number, enabled: boolean) {
  const latest = useRef(poll);
  latest.current = poll;
  useEffect(() => {
    if (!enabled) return;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    const tick = async () => {
      if (stopped) return;
      if (document.visibilityState === "visible") {
        try {
          if (await latest.current()) return;
        } catch {
          // Сеть пропала на минуту — попробуем на следующем шаге.
        }
      }
      if (!stopped) timer = setTimeout(tick, interval);
    };
    timer = setTimeout(tick, interval);
    const back = () => {
      if (document.visibilityState !== "visible") return;
      clearTimeout(timer);
      void tick();
    };
    document.addEventListener("visibilitychange", back);
    return () => {
      stopped = true;
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", back);
    };
  }, [interval, enabled]);
}

/** Подходит ли экран под условие. До загрузки скриптов — нет. */
export function useMedia(query: string): boolean {
  const [matches, setMatches] = useState(false);
  useEffect(() => {
    const media = window.matchMedia(query);
    const update = () => setMatches(media.matches);
    update();
    media.addEventListener("change", update);
    return () => media.removeEventListener("change", update);
  }, [query]);
  return matches;
}

/**
 * Поворот телефона, экранная клавиатура или растянутое окно не прячут поле, в
 * которое человек пишет. Если он сам прокрутил страницу дальше, не мешаем.
 */
export function useFieldInSight(): void {
  useEffect(() => {
    let seen = false;
    // Переключатели сюда не входят: писать в них нечего.
    const field = () => document.querySelector("input:read-write:focus");
    const visible = (el: Element) => {
      const { top, bottom } = el.getBoundingClientRect();
      return bottom > 0 && top < window.innerHeight;
    };
    const note = () => {
      const now = field();
      seen = now !== null && visible(now);
    };
    const resized = () => {
      const now = field();
      if (now && seen && !visible(now)) now.scrollIntoView({ block: "center" });
    };
    document.addEventListener("focusin", note);
    document.addEventListener("scroll", note, { passive: true });
    window.addEventListener("resize", resized);
    return () => {
      document.removeEventListener("focusin", note);
      document.removeEventListener("scroll", note);
      window.removeEventListener("resize", resized);
    };
  }, []);
}

/** Обратный отсчёт секунд до нуля. */
export function useCountdown(seconds: number, key: unknown): number {
  const [left, setLeft] = useState(seconds);
  // biome-ignore lint/correctness/useExhaustiveDependencies: key начинает отсчёт заново
  useEffect(() => {
    setLeft(seconds);
    if (seconds <= 0) return;
    const end = Date.now() + seconds * 1000;
    const timer = setInterval(() => {
      const now = Math.max(0, Math.ceil((end - Date.now()) / 1000));
      setLeft(now);
      if (now === 0) clearInterval(timer);
    }, 250);
    return () => clearInterval(timer);
  }, [seconds, key]);
  return left;
}

/** Значение, которое переживает перезагрузку вкладки (sessionStorage). */
export const stash = {
  get<T>(key: string): T | null {
    try {
      return JSON.parse(window.sessionStorage.getItem(`hv:${key}`) ?? "null") as T | null;
    } catch {
      return null;
    }
  },
  set(key: string, value: unknown): void {
    try {
      if (value === null) window.sessionStorage.removeItem(`hv:${key}`);
      else window.sessionStorage.setItem(`hv:${key}`, JSON.stringify(value));
    } catch {
      // Хранилище закрыто настройками браузера — обойдёмся без него.
    }
  },
  /** То же, но надолго (localStorage): мелкие предпочтения, ничего личного. */
  recall<T>(key: string): T | null {
    try {
      return JSON.parse(window.localStorage.getItem(`hv:${key}`) ?? "null") as T | null;
    } catch {
      return null;
    }
  },
  remember(key: string, value: string): void {
    try {
      window.localStorage.setItem(`hv:${key}`, JSON.stringify(value));
    } catch {
      // То же самое.
    }
  },
};
