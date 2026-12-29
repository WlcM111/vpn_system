import { type ReactNode, useEffect, useRef } from "react";
import { Mark } from "../art/house.tsx";
import { date, days } from "../lib/format.ts";
import { useMedia } from "../lib/hooks.ts";
import type { Access } from "../lib/types.ts";
import { litWindows } from "../screens/cabinet.tsx";
import { Button, ButtonLink, LoadError, Skeleton } from "../ui/controls.tsx";
import { Icon, type IconName } from "../ui/icons.tsx";
import { useConfig } from "./data.tsx";
import { Link, useRouter } from "./router.tsx";
import { useSession } from "./session.tsx";

function Brand({ to }: { to: string }) {
  return (
    <Link to={to} className="brand" aria-label={to === "/" ? "House VPN, на главную" : "House VPN, в кабинет"}>
      <Mark />
      <span>House VPN</span>
    </Link>
  );
}

const sections = [
  { to: "/#why", title: "Где пригодится" },
  { to: "/#how", title: "Как подключиться" },
  { to: "/#prices", title: "Тарифы" },
  { to: "/#faq", title: "Вопросы" },
];

/** Публичные страницы: разделы главной, помощь и вход. */
export function PublicLayout({ children }: { children: ReactNode }) {
  const { path } = useRouter();
  const { me } = useSession();
  const menu = useRef<HTMLDialogElement>(null);
  const close = () => menu.current?.close();
  // Окно растянули, и разделы уже видны в шапке: меню больше не нужно.
  const wide = useMedia("(width >= 60rem)");
  useEffect(() => {
    if (wide) menu.current?.close();
  }, [wide]);
  const dark = path === "/" || path === "/login";
  return (
    <div className="site" data-dark={dark || undefined}>
      <a className="skip" href="#content">
        К содержанию
      </a>
      <header className="top">
        <Brand to="/" />
        <nav aria-label="Разделы">
          {sections.map((s) => (
            <Link key={s.to} to={s.to}>
              {s.title}
            </Link>
          ))}
          <Link to="/help" aria-current={path === "/help" ? "page" : undefined}>
            Помощь
          </Link>
        </nav>
        {me?.signed_in ? (
          <ButtonLink to="/app" tone="plain">
            Кабинет
          </ButtonLink>
        ) : (
          path !== "/login" && (
            <ButtonLink to="/login" tone="plain">
              Войти
            </ButtonLink>
          )
        )}
        <button
          type="button"
          className="icon-button menu-button"
          aria-label="Меню"
          onClick={() => menu.current?.showModal()}
        >
          <Icon name="menu" />
        </button>
      </header>
      <dialog ref={menu} className="menu" aria-label="Меню">
        <button type="button" className="icon-button" aria-label="Закрыть меню" onClick={close}>
          <Icon name="close" />
        </button>
        <nav aria-label="Меню">
          {sections.map((s) => (
            <Link key={s.to} to={s.to} onClick={close}>
              {s.title}
            </Link>
          ))}
          <Link to="/help" onClick={close}>
            Помощь
          </Link>
          <Link to={me?.signed_in ? "/app" : "/login"} onClick={close}>
            {me?.signed_in ? "Кабинет" : "Войти"}
          </Link>
        </nav>
      </dialog>
      <div id="content">{children}</div>
      <SiteFooter />
    </div>
  );
}

function SiteFooter() {
  const { legal, support, bot } = useConfig();
  return (
    <footer className="bottom">
      <div>
        <Brand to="/" />
        <p>
          Есть и бот: <a href={`https://t.me/${bot}`}>@{bot}</a>. Аккаунт общий с сайтом.
        </p>
      </div>
      <nav aria-label="Документы">
        {legal.map((d) => (
          <Link key={d.key} to={`/legal/${d.key}`}>
            {d.title}
          </Link>
        ))}
      </nav>
      <nav aria-label="Поддержка">
        <Link to="/help">Помощь</Link>
        <a href={`mailto:${support.email}`}>{support.email}</a>
        <a href={`https://t.me/${support.telegram}`}>@{support.telegram}</a>
      </nav>
    </footer>
  );
}

const tabs: { to: string; title: string; icon: IconName }[] = [
  { to: "/app", title: "Дом", icon: "home" },
  { to: "/app/connect", title: "Подключение", icon: "plug" },
  { to: "/app/plans", title: "Тарифы", icon: "tag" },
  { to: "/app/friends", title: "Друзья", icon: "friends" },
  { to: "/app/settings", title: "Настройки", icon: "settings" },
];

/** Кабинет: сверху знак, разделы и состояние доступа; на телефоне разделы — внизу. */
export function CabinetLayout({ children }: { children: ReactNode }) {
  const { path, search } = useRouter();
  const { me, error, refresh } = useSession();
  return (
    <div className="site cabinet-site">
      <a className="skip" href="#content">
        К содержанию
      </a>
      <header className="top">
        <Brand to="/app" />
        {me?.signed_in && (
          <>
            <nav aria-label="Кабинет" className="tabs">
              {tabs.map((t) => (
                <Link key={t.to} to={t.to} aria-current={path === t.to ? "page" : undefined}>
                  <Icon name={t.icon} />
                  <span>{t.title}</span>
                </Link>
              ))}
            </nav>
            <Gauge access={me.access} />
          </>
        )}
      </header>
      <div id="content">
        {me?.signed_in ? (
          children
        ) : (
          <main className="page narrow">
            {error ? (
              <>
                <h1>Кабинет</h1>
                <LoadError error={error} retry={() => void refresh()} />
              </>
            ) : me ? (
              <SignedOut next={path + search} />
            ) : (
              <>
                <h1 className="sr-only">Кабинет</h1>
                <Skeleton rows={5} />
              </>
            )}
          </main>
        )}
      </div>
    </div>
  );
}

function SignedOut({ next }: { next: string }) {
  const { navigate } = useRouter();
  return (
    <>
      <h1>Войдите в аккаунт</h1>
      <p className="lead">После входа вы вернётесь на эту страницу.</p>
      <Button onClick={() => navigate(`/login?next=${encodeURIComponent(next)}`)}>Войти</Button>
    </>
  );
}

/** Семь окошек в шапке: сколько дней доступа осталось. */
function Gauge({ access }: { access: Access }) {
  const lit = litWindows(access);
  const text = lit ? days(access.days_left) : "нет доступа";
  return (
    <Link
      to="/app"
      className="gauge"
      aria-label={lit && access.until ? `${text}: доступ до ${date(access.until)}` : text}
    >
      <span aria-hidden="true">
        {Array.from({ length: 7 }, (_, i) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: семь одинаковых окон
          <i key={i} data-lit={i < lit || undefined} />
        ))}
      </span>
      {text}
    </Link>
  );
}
