import { useEffect, useId, useRef, useState } from "react";
import { useConfig } from "../app/data.tsx";
import { Link } from "../app/router.tsx";
import { type ApiError, api, asApiError } from "../lib/api.ts";
import { currentPlatform, isPhone } from "../lib/device.ts";
import { moment } from "../lib/format.ts";
import { stash, usePolling } from "../lib/hooks.ts";
import type { ConnectLink, Offer, PlatformId, RecentDevice, SiteConfig, VpnApp } from "../lib/types.ts";
import { Button, ButtonLink, ButtonOut, CopyButton, More, Notice, Qr, Skeleton } from "./controls.tsx";
import { Icon } from "./icons.tsx";

/**
 * Подключение: устройство → приложение → «Подключить». Всё на одном экране:
 * у кого приложение уже стоит, сразу нажимает последнюю кнопку.
 *
 * Кнопка открывает ровно то приложение, которое выбрано, поэтому список виден
 * сразу: у прежних пользователей стоит не обязательно рекомендованное. Выбор
 * запоминается. Если приложение не открылось, страница замечает это сама и
 * предлагает установить его, открыть другое или добавить подписку вручную.
 *
 * Личная ссылка приходит POST-запросом и живёт только в памяти страницы.
 */
interface Props {
  /** Билет из кнопки бота; без него ссылка берётся по сессии. */
  ticket?: string;
  /** Устройство и приложение, выбранные в боте. */
  start?: Choice | undefined;
  /** «Подключить» уже нажали в боте: открыть приложение сразу. */
  auto?: boolean;
  onError?: (error: ApiError) => void;
}

export interface Choice {
  platform: PlatformId;
  app: string;
}

const offersOf = (config: SiteConfig, platform: PlatformId): Offer[] => config.offers[platform] ?? [];

/** Приложение для устройства: прошлый выбор, а без него — рекомендованное. */
const usualApp = (config: SiteConfig, platform: PlatformId): string => {
  const offers = offersOf(config, platform);
  const last = stash.recall<string>(`app:${platform}`);
  return (offers.find((o) => o.app === last) ?? offers[0])?.app ?? "";
};

/** Выбор из бота, а без него — текущее устройство. */
const firstChoice = (config: SiteConfig, here: PlatformId, start: Choice | undefined): Choice =>
  start && offersOf(config, start.platform).some((o) => o.app === start.app)
    ? start
    : { platform: here, app: usualApp(config, here) };

/** Попытка открыть приложение; auto — без нажатия, сразу после перехода из бота. */
interface Launch {
  n: number;
  auto?: boolean;
}

type Outcome = "wait" | "left" | "stuck";

/**
 * Открылось ли приложение. Браузер об этом не сообщает и не говорит, установлено
 * ли оно: если нет, он просто ничего не делает. Но видно, что страница ушла на
 * задний план: приложение открылось. Если она всё ещё перед глазами — нет.
 *
 * На компьютере окно браузера остаётся на виду и под открытым приложением, там
 * признак — потеря фокуса. На телефоне фокус забирает и системное сообщение
 * «адрес недействителен», поэтому он не в счёт.
 */
function useOutcome(launch: Launch | null, byFocus: boolean) {
  const [outcome, setOutcome] = useState<Outcome>("wait");
  useEffect(() => {
    setOutcome("wait");
    if (!launch) return;
    const timer = setTimeout(() => setOutcome("stuck"), 2500);
    const left = () => {
      clearTimeout(timer);
      setOutcome("left");
    };
    const hidden = () => {
      if (document.visibilityState === "hidden") left();
    };
    hidden();
    document.addEventListener("visibilitychange", hidden);
    if (byFocus) window.addEventListener("blur", left);
    return () => {
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", hidden);
      window.removeEventListener("blur", left);
    };
  }, [launch, byFocus]);
  return [outcome, setOutcome] as const;
}

export function ConnectFlow({ ticket, start, auto = false, onError }: Props) {
  const config = useConfig();
  // Заранее, на сервере, этот блок не собирается: он появляется после входа или
  // проверки билета. Поэтому устройство известно сразу, и страница не прыгает.
  const [here] = useState(currentPlatform);
  const [choice, setChoice] = useState(() => firstChoice(config, here, start));
  const [link, setLink] = useState<ConnectLink>();
  const [error, setError] = useState<ApiError | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [launch, setLaunch] = useState<Launch | null>(null);
  const [outcome, setOutcome] = useOutcome(launch, !isPhone(here));
  const [manual, setManual] = useState(false);
  const manualRef = useRef<HTMLDetailsElement>(null);

  const { platform, app: appKey } = choice;
  const report = useRef(onError);
  report.current = onError;
  // biome-ignore lint/correctness/useExhaustiveDependencies: attempt повторяет загрузку
  useEffect(() => {
    const stop = new AbortController();
    setLink(undefined);
    setError(null);
    const request = ticket
      ? api<ConnectLink>("connect/open", { ticket, platform, app: appKey }, stop.signal)
      : api<ConnectLink>("access/link", { platform, app: appKey }, stop.signal);
    request.then(setLink, (e: unknown) => {
      if (stop.signal.aborted) return;
      const failure = asApiError(e);
      setError(failure);
      report.current?.(failure);
    });
    return () => stop.abort();
  }, [platform, appKey, ticket, attempt]);

  // Приложение для телефона, а страница открыта на компьютере, — и наоборот.
  const otherDevice = platform !== here && (isPhone(platform) || isPhone(here));

  // Из бота человек пришёл, уже нажав «Подключить»: второе нажатие не нужно. Если
  // браузер не разрешит открыть приложение без него, останется обычная кнопка.
  const autoStarted = useRef(false);
  const importUrl = link?.import_url;
  useEffect(() => {
    if (!auto || autoStarted.current || !importUrl || otherDevice) return;
    autoStarted.current = true;
    setLaunch({ n: 1, auto: true });
    window.location.assign(importUrl);
  }, [auto, importUrl, otherDevice]);

  const offer = offersOf(config, platform).find((o) => o.app === appKey);
  const app = config.apps[appKey];
  if (!offer || !app) return null;

  const pick = (next: Choice) => {
    setChoice(next);
    setLaunch(null);
    setManual(false);
  };
  const pickApp = (key: string) => {
    stash.remember(`app:${platform}`, key);
    pick({ platform, app: key });
  };
  const press = () => setLaunch((now) => ({ n: (now?.n ?? 0) + 1 }));
  /** Другое приложение уже открывается по своей ссылке: остаётся показать его. */
  const switchTo = (key: string) => {
    pickApp(key);
    press();
  };
  const openManual = () => {
    setManual(true);
    requestAnimationFrame(() => manualRef.current?.scrollIntoView({ block: "nearest" }));
  };
  // Неудача попытки без нажатия ничего не значит: браузер мог её не разрешить.
  const state = launch === null || (launch.auto && outcome === "stuck") ? "ready" : outcome;

  return (
    <div className="connect">
      <Devices compact value={platform} onChange={(next) => pick({ platform: next, app: usualApp(config, next) })} />

      <section className="connect-app" aria-label="Приложение и подключение">
        <Apps choice={choice} onPick={pickApp} />
        <div className="connect-about">
          <p className="muted">
            {offer.recommended && "Рекомендуем. "}
            {offer.note ?? sources[offer.store]}
            {offer.foreign_store && (
              <>
                {" "}
                <Link to="/help/apple-region">Как сменить страну</Link>
              </>
            )}
          </p>
          {offer.install_url && <Install offer={offer} name={app.name} tone="plain" />}
        </div>

        <div className="connect-go">
          {error ? (
            <Notice
              tone="error"
              title="Не удалось получить вашу ссылку"
              action={
                <Button tone="plain" icon="refresh" onClick={() => setAttempt((n) => n + 1)}>
                  Попробовать ещё раз
                </Button>
              }
            >
              {error.message}
            </Notice>
          ) : otherDevice ? (
            link ? (
              <Handoff link={link} to={platform} here={here} />
            ) : (
              <Skeleton rows={5} />
            )
          ) : (
            <>
              {!link ? (
                <Button icon="plug" wide busy>
                  Подключить
                </Button>
              ) : link.import_url ? (
                <ButtonOut href={link.import_url} icon="plug" wide onClick={press}>
                  Подключить
                </ButtonOut>
              ) : (
                <Button
                  icon="plug"
                  wide
                  onClick={() => {
                    openManual();
                    press();
                  }}
                >
                  Подключить
                </Button>
              )}
              {!offer.direct ? (
                <p className="hint">Покажем, как добавить подписку в {app.name}. Приложение должно быть установлено.</p>
              ) : state === "wait" ? (
                <p className="hint">Открываем {app.name}…</p>
              ) : state === "left" ? (
                <p className="hint">
                  {app.name} не открылся?{" "}
                  <button type="button" className="text-button" onClick={() => setOutcome("stuck")}>
                    Что можно сделать
                  </button>
                </p>
              ) : state === "stuck" && link && !manual ? (
                <NotOpened link={link} offer={offer} app={app} onOther={switchTo} onManual={openManual} />
              ) : (
                <p className="hint">
                  Откроется {app.name}, если он уже установлен. Стоит другое приложение? Выберите его выше.
                </p>
              )}
            </>
          )}
          {/* О подключении имеет смысл спрашивать, когда приложение уже могло открыться. */}
          {link && launch && (manual || state === "left") && <Verify key={launch.n} {...(ticket ? { ticket } : {})} />}
        </div>
      </section>

      {!error && (
        <More
          label="Добавить вручную"
          className="manual"
          ref={manualRef}
          open={manual}
          onToggle={(event) => setManual(event.currentTarget.open)}
        >
          {link ? <Manual app={app} link={link} /> : <Skeleton rows={5} />}
        </More>
      )}
    </div>
  );
}

interface DevicesProps {
  value: PlatformId | undefined;
  onChange: (p: PlatformId) => void;
  /** На телефоне видно только выбранное: устройство уже определено, и выбор нужен редко. */
  compact?: boolean;
}

export function Devices({ value, onChange, compact = false }: DevicesProps) {
  const { platforms } = useConfig();
  const [all, setAll] = useState(!compact);
  const name = useId();
  const field = useRef<HTMLFieldSetElement>(null);
  return (
    <fieldset className="devices" ref={field} data-all={all || undefined}>
      <legend>Устройство</legend>
      {platforms.map((p) => (
        <label key={p.id}>
          <input
            type="radio"
            name={name}
            value={p.id}
            checked={value === p.id}
            onChange={() => onChange(p.id)}
            // Стрелками выбор перебирают, поэтому список сворачивает только нажатие.
            onClick={(event) => event.detail > 0 && compact && setAll(false)}
          />
          <span className="device">
            <Icon name={isPhone(p.id) ? "phone" : "desktop"} />
            {p.title}
          </span>
        </label>
      ))}
      <Button
        tone="quiet"
        onClick={() => {
          setAll(true);
          field.current?.querySelector<HTMLInputElement>("input:checked")?.focus();
        }}
      >
        Другое устройство
      </Button>
    </fieldset>
  );
}

/** Откуда скачивается приложение, если у него нет своего пояснения. */
const sources: Record<string, string> = {
  "App Store": "Есть в App Store.",
  "Google Play": "Есть в Google Play.",
  "Сайт разработчика": "Скачивается с сайта разработчика.",
};

function Install({ offer, name, tone }: { offer: Offer; name: string; tone: "main" | "plain" }) {
  return (
    <ButtonOut
      href={offer.install_url ?? ""}
      target="_blank"
      tone={tone}
      icon="download"
      aria-label={`Установить ${name}: ${offer.store}`}
    >
      Установить {name}
    </ButtonOut>
  );
}

function Apps({ choice, onPick }: { choice: Choice; onPick: (app: string) => void }) {
  const config = useConfig();
  const name = useId();
  return (
    <fieldset className="apps">
      <legend>Приложение</legend>
      {offersOf(config, choice.platform).map((o) => (
        <label key={o.app}>
          <input type="radio" name={name} checked={o.app === choice.app} onChange={() => onPick(o.app)} />
          <span className="app">{config.apps[o.app]?.name}</span>
        </label>
      ))}
    </fieldset>
  );
}

/** Приложение не открылось: что с этим сделать — по порядку, от частой причины к редкой. */
function NotOpened({
  link,
  offer,
  app,
  onOther,
  onManual,
}: {
  link: ConnectLink;
  offer: Offer;
  app: VpnApp;
  onOther: (app: string) => void;
  onManual: () => void;
}) {
  const { apps } = useConfig();
  const browser = { ios: "Safari", android: "Chrome", windows: "Chrome или Edge", macos: "Safari", linux: "Chrome" };
  const box = useRef<HTMLDivElement>(null);
  useEffect(() => {
    box.current?.scrollIntoView({ block: "nearest" });
  }, []);
  return (
    <div className="connect-stuck" ref={box}>
      <Notice
        tone="error"
        title="Приложение не открылось"
        action={offer.install_url && <Install offer={offer} name={app.name} tone="main" />}
      >
        Скорее всего, {app.name} на этом устройстве не установлен.
      </Notice>
      {link.others && link.others.length > 0 && (
        <div className="connect-others">
          <p>
            <b>Стоит другое приложение?</b> Откройте подписку в нём:
          </p>
          <ul className="apps">
            {link.others.map((o) => (
              <li key={o.app}>
                {/* Экран меняется после перехода по ссылке: до него она должна остаться на месте. */}
                <a className="app" href={o.import_url} onClick={() => setTimeout(() => onOther(o.app))}>
                  {apps[o.app]?.name}
                </a>
              </li>
            ))}
          </ul>
        </div>
      )}
      <p>
        <b>Приложение есть, но не открывается?</b> Скопируйте адрес этой страницы и откройте его в{" "}
        {browser[link.platform]}&nbsp;— или{" "}
        <button type="button" className="text-button" onClick={onManual}>
          добавьте подписку вручную
        </button>
        .
      </p>
      <CopyButton text={link.handoff_url}>Скопировать адрес</CopyButton>
    </div>
  );
}

function Handoff({ link, to, here }: { link: ConnectLink; to: PlatformId; here: PlatformId }) {
  const { platforms } = useConfig();
  const title = platforms.find((p) => p.id === to)?.title;
  if (isPhone(here)) {
    return (
      <>
        <p>
          Вы выбрали <b>{title}</b>, а страница открыта на другом устройстве. Откройте её на нужном: войдите в аккаунт
          там же или отправьте себе эту ссылку.
        </p>
        <CopyButton text={link.handoff_url}>Скопировать адрес</CopyButton>
      </>
    );
  }
  return (
    <div className="qr-row">
      <Qr rows={link.handoff_qr} label="QR-код: открыть эту страницу на телефоне" />
      <div>
        <p>
          <b>Продолжите на телефоне.</b> Наведите на код камеру: откроется эта же страница, останется нажать
          «Подключить».
        </p>
        <p className="muted">Код открывает доступ к вашей подписке. Никому его не показывайте.</p>
      </div>
    </div>
  );
}

function Manual({ app, link }: { app: VpnApp; link: ConnectLink }) {
  const [visible, setVisible] = useState(false);
  const cut = link.subscription_url.lastIndexOf("/") + 1;
  return (
    <div className="manual-body">
      <ol>
        <li>
          <p>Скопируйте свою ссылку.</p>
          <div className="secret">
            <code>{visible ? link.subscription_url : `${link.subscription_url.slice(0, cut)}••••••••`}</code>
            <button
              type="button"
              className="icon-button"
              aria-pressed={visible}
              aria-label="Показать ссылку"
              onClick={() => setVisible((v) => !v)}
            >
              <Icon name={visible ? "eyeOff" : "eye"} />
            </button>
          </div>
          <CopyButton text={link.subscription_url}>Скопировать ссылку</CopyButton>
        </li>
        {app.manual.map((step) => (
          <li key={step}>
            <p>{step}</p>
          </li>
        ))}
      </ol>
      <More label="Сканировать из приложения">
        <div className="qr-row">
          <Qr rows={link.qr} label="QR-код с вашей ссылкой подписки" />
          <p>
            Если в приложении есть сканер, наведите его на код. Ссылка личная: по ней можно пользоваться вашей
            подпиской.
          </p>
        </div>
      </More>
    </div>
  );
}

/**
 * Проверка подключения. Нажатие кнопки ничего не доказывает, поэтому успех —
 * только когда сервер увидел трафик или вход после нажатия. Раньше этого видно,
 * что приложение получило подписку — или почему не получило.
 */
function Verify({ ticket }: { ticket?: string }) {
  const started = useRef(Date.now());
  const [asked, setAsked] = useState(false);
  const [seen, setSeen] = useState<string>();
  const [device, setDevice] = useState<RecentDevice>();
  const [late, setLate] = useState(false);
  const box = useRef<HTMLDivElement>(null);
  // Результат может оказаться ниже края экрана: человек вернулся из приложения.
  // biome-ignore lint/correctness/useExhaustiveDependencies: прокрутка — при смене состояния
  useEffect(() => {
    // Без фигурных скобок React принял бы ответ за функцию очистки: в новых
    // браузерах scrollIntoView возвращает Promise.
    box.current?.scrollIntoView({ block: "nearest" });
  }, [seen, late, device?.status]);

  usePolling(
    async () => {
      const status = await api<{ seen?: string | null; device?: RecentDevice | null; now: string }>(
        "connect/status",
        ticket ? { ticket } : {},
      );
      setAsked(true);
      // Момент нажатия по часам сервера. На телефоне приложение получает подписку,
      // пока эта страница скрыта: отсчёт от первого ответа её бы пропустил.
      const since = started.current + Date.parse(status.now) - Date.now() - 2000;
      if (status.device && Date.parse(status.device.at) > since) setDevice(status.device);
      if (status.seen && Date.parse(status.seen) > since) {
        setSeen(status.seen);
        return true;
      }
      return false;
    },
    asked ? 5000 : 200,
    !seen,
  );
  useEffect(() => {
    const timer = setTimeout(() => setLate(true), 180_000);
    return () => clearTimeout(timer);
  }, []);

  return (
    <div className="connect-verify" ref={box}>
      {seen ? (
        <Notice tone="good" title="VPN работает">
          Сервер увидел ваше подключение {moment(seen)}.
        </Notice>
      ) : device && device.status !== "active" ? (
        <Refused device={device} />
      ) : late ? (
        <Notice title="Подключения пока не видно">
          Проверьте, что в приложении выбран сервер и VPN включён, и откройте любой сайт. Не получается&nbsp;—{" "}
          <Link to="/help">напишите нам</Link>, поможем.
        </Notice>
      ) : (
        <Notice tone="wait" title={device ? `Подписка добавлена: ${device.name}` : "Ждём подключения"}>
          Включите VPN в приложении и откройте любой сайт. Серверы сообщают о подключениях раз в минуту&nbsp;— здесь
          появится отметка.
        </Notice>
      )}
    </div>
  );
}

/** Приложение обновило подписку, но доступа этому устройству нет. */
function Refused({ device }: { device: RecentDevice }) {
  if (device.reason === "trial_used") {
    return (
      <Notice
        tone="error"
        title="Пробный период на этом устройстве уже был"
        action={<ButtonLink to="/app/plans">Выбрать тариф</ButtonLink>}
      >
        {device.name} подключится сразу после оплаты.
      </Notice>
    );
  }
  return (
    <Notice
      tone="error"
      title={device.status === "blocked" ? "Это устройство убрано из подписки" : "Для этого устройства нет места"}
      action={<ButtonLink to="/app/devices">Открыть «Устройства»</ButtonLink>}
    >
      {device.status === "blocked"
        ? `${device.name}: верните его в разделе «Устройства» и обновите подписку в приложении.`
        : `${device.name} не подключится, пока все места заняты. Уберите другое устройство или добавьте место.`}
    </Notice>
  );
}
