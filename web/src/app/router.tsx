import {
  type AnchorHTMLAttributes,
  createContext,
  type MouseEvent,
  type ReactNode,
  use,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { flushSync } from "react-dom";

/**
 * Маршрутизация сайта: History API, переход с раскрытием «проёма» из точки
 * нажатия (View Transitions), прокрутка и фокус. Своя, потому что нужно ровно
 * это: полтора десятка адресов без вложенных загрузчиков.
 */

export interface Place {
  path: string;
  search: string;
}

interface Router extends Place {
  navigate: (to: string, options?: { replace?: boolean }) => void;
}

const RouterContext = createContext<Router | null>(null);

export function useRouter(): Router {
  const router = use(RouterContext);
  if (!router) throw new Error("router is missing");
  return router;
}

/** Параметр адреса: ?next=… */
export const useQuery = (name: string): string | null => new URLSearchParams(useRouter().search).get(name);

const place = (): Place => ({ path: window.location.pathname, search: window.location.search });

/** Человек просил систему о меньшем движении. */
export const calm = (): boolean => window.matchMedia("(prefers-reduced-motion: reduce)").matches;

let origin: { x: number; y: number } | null = null;

function show(update: () => void): void {
  if (!document.startViewTransition || calm() || document.visibilityState !== "visible") {
    update();
    return;
  }
  const root = document.documentElement.style;
  root.setProperty("--open-x", `${origin?.x ?? window.innerWidth / 2}px`);
  root.setProperty("--open-y", `${origin?.y ?? window.innerHeight / 2}px`);
  origin = null;
  const transition = document.startViewTransition(() => flushSync(update));
  // Прерванный переход (второе нажатие) — не ошибка: новый экран уже показан.
  transition.ready.catch(() => undefined);
  transition.finished.catch(() => undefined);
  passClick(transition);
}

const controls = "a,button,input,label,summary";

/**
 * Пока экран раскрывается, браузер отдаёт нажатия всей странице, а не кнопке под
 * указателем; Firefox — тому, что лежит под меню кабинета. Поэтому первое нажатие
 * сразу завершает раскрытие и доходит до цели. Кнопка, которая получила его сама,
 * второй раз не нажимается.
 */
function passClick(transition: ViewTransition): void {
  const click = async ({ target, clientX, clientY }: globalThis.MouseEvent) => {
    if (target instanceof Element && target.closest(controls)) return;
    await transition.finished.catch(() => undefined);
    const control = document.elementFromPoint(clientX, clientY)?.closest<HTMLElement>(controls);
    control?.focus();
    control?.click();
  };
  const press = () => {
    transition.skipTransition();
    window.addEventListener("click", click, { capture: true, once: true });
  };
  const stop = () => window.removeEventListener("pointerdown", press, { capture: true });
  window.addEventListener("pointerdown", press, { capture: true, once: true });
  transition.finished.then(stop, stop);
}

/**
 * Встаёт на раздел из адреса или на указанную высоту. Фокус — на заголовке:
 * программа чтения объявит его, а клавиатура продолжит оттуда.
 */
function stand(hash: string, top: number, behavior: ScrollBehavior = "instant"): void {
  const section = hash ? document.getElementById(hash) : null;
  if (section) section.scrollIntoView({ behavior });
  else window.scrollTo({ top, behavior });
  const heading = (section ?? document.querySelector("main"))?.querySelector<HTMLElement>("h1,h2");
  heading?.setAttribute("tabindex", "-1");
  heading?.focus({ preventScroll: true });
}

export function RouterProvider({ initial, children }: { initial: Place; children: ReactNode }) {
  const [current, setCurrent] = useState(initial);
  const goal = useRef<{ hash: string; top: number } | null>(null);
  const here = useRef(initial);

  const navigate = useCallback((to: string, options: { replace?: boolean } = {}) => {
    const url = new URL(to, window.location.href);
    if (url.origin !== window.location.origin) {
      window.location.assign(url.href);
      return;
    }
    const hash = url.hash.slice(1);
    const samePage = url.pathname === window.location.pathname && url.search === window.location.search;
    if (samePage && hash) {
      window.history.replaceState(null, "", url.href);
      stand(hash, 0, calm() ? "instant" : "smooth");
      return;
    }
    window.history.replaceState({ scroll: window.scrollY }, "");
    window.history[options.replace || samePage ? "replaceState" : "pushState"](null, "", url.href);
    goal.current = { hash, top: 0 };
    show(() => setCurrent({ path: url.pathname, search: url.search }));
  }, []);

  useEffect(() => {
    window.history.scrollRestoration = "manual";
    if (window.location.search) setCurrent(place());
    const back = (event: PopStateEvent) => {
      const left = event.state as { scroll?: number } | null;
      const next = place();
      // Ссылка «К содержанию» или правка адреса: на место внутри страницы
      // браузер встал сам, вмешиваться нельзя.
      if (!left && next.path === here.current.path && next.search === here.current.search) return;
      goal.current = { hash: left ? "" : window.location.hash.slice(1), top: left?.scroll ?? 0 };
      show(() => setCurrent(next));
    };
    window.addEventListener("popstate", back);
    return () => window.removeEventListener("popstate", back);
  }, []);

  // Место выбирается сразу после отрисовки нового экрана, до того как переход
  // его покажет: раньше раздела, на который ведёт ссылка, на странице ещё нет.
  useLayoutEffect(() => {
    here.current = current;
    const spot = goal.current;
    if (!spot) return;
    goal.current = null;
    stand(spot.hash, spot.top);
  }, [current]);

  const value = useMemo(() => ({ ...current, navigate }), [current, navigate]);
  return <RouterContext value={value}>{children}</RouterContext>;
}

type LinkProps = AnchorHTMLAttributes<HTMLAnchorElement> & { to: string };

export function Link({ to, onClick, ...rest }: LinkProps) {
  const { navigate } = useRouter();
  const click = (event: MouseEvent<HTMLAnchorElement>) => {
    onClick?.(event);
    if (
      event.defaultPrevented ||
      event.button !== 0 ||
      event.metaKey ||
      event.ctrlKey ||
      event.shiftKey ||
      event.altKey
    )
      return;
    event.preventDefault();
    // У нажатия с клавиатуры координат нет — берём центр ссылки.
    const box = event.currentTarget.getBoundingClientRect();
    origin =
      event.detail === 0
        ? { x: box.left + box.width / 2, y: box.top + box.height / 2 }
        : { x: event.clientX, y: event.clientY };
    navigate(to);
  };
  return <a href={to} onClick={click} {...rest} />;
}
