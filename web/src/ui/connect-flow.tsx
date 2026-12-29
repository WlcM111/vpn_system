import { useEffect, useId, useRef, useState } from "react";
import { useConfig } from "../app/data.tsx";
import { Link } from "../app/router.tsx";
import { type ApiError, api, asApiError } from "../lib/api.ts";
import { currentPlatform, isPhone } from "../lib/device.ts";
import { moment } from "../lib/format.ts";
import { usePolling } from "../lib/hooks.ts";
import type { ConnectLink, Offer, PlatformId, SiteConfig, VpnApp } from "../lib/types.ts";
import { Button, ButtonOut, CopyButton, More, Notice, Qr, Skeleton } from "./controls.tsx";
import { Icon } from "./icons.tsx";

/**
 * Подключение: устройство → приложение → «Подключить». Всё на одном экране:
 * у кого приложение уже стоит, сразу нажимает третью кнопку.
 *
 * Личная ссылка приходит POST-запросом и живёт только в памяти страницы.
 */
interface Props {
  /** Билет из кнопки бота; без него ссылка берётся по сессии. */
  ticket?: string;
  /** Устройство и приложение, выбранные в боте. */
  start?: Choice | undefined;
  onError?: (error: ApiError) => void;
}

export interface Choice {
  platform: PlatformId;
  app: string;
}

const offersOf = (config: SiteConfig, platform: PlatformId): Offer[] => config.offers[platform] ?? [];

/** Без выбора из бота — текущее устройство и первое, рекомендованное, приложение для него. */
const firstChoice = (config: SiteConfig, here: PlatformId, start: Choice | undefined): Choice =>
  start && offersOf(config, start.platform).some((o) => o.app === start.app)
    ? start
    : { platform: here, app: offersOf(config, here)[0]?.app ?? "" };

export function ConnectFlow({ ticket, start, onError }: Props) {
  const config = useConfig();
  const [here, setHere] = useState<PlatformId>();
  const [choice, setChoice] = useState<Choice>();
  const [link, setLink] = useState<ConnectLink>();
  const [error, setError] = useState<ApiError | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [pressed, setPressed] = useState(0);
  const [manual, setManual] = useState(false);
  const manualRef = useRef<HTMLDetailsElement>(null);

  useEffect(() => {
    const now = currentPlatform();
    setHere(now);
    setChoice(firstChoice(config, now, start));
  }, [config, start]);

  const { platform, app: appKey } = choice ?? {};
  const report = useRef(onError);
  report.current = onError;
  // biome-ignore lint/correctness/useExhaustiveDependencies: attempt повторяет загрузку
  useEffect(() => {
    if (!platform || !appKey) return;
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

  if (!choice || !here) return <Skeleton rows={5} />;
  const offer = offersOf(config, choice.platform).find((o) => o.app === choice.app);
  const app = config.apps[choice.app];
  if (!offer || !app) return null;

  const pick = (next: Choice) => {
    setChoice(next);
    setPressed(0);
    setManual(false);
  };
  const openManual = () => {
    setManual(true);
    requestAnimationFrame(() => manualRef.current?.scrollIntoView({ block: "nearest" }));
  };
  // Приложение для телефона, а страница открыта на компьютере.
  const otherDevice = choice.platform !== here && (isPhone(choice.platform) || isPhone(here));

  return (
    <div className="connect">
      <Devices
        compact
        value={choice.platform}
        onChange={(next) => pick({ platform: next, app: offersOf(config, next)[0]?.app ?? "" })}
      />

      <section className="connect-app" aria-labelledby="connect-app-name">
        <h2 id="connect-app-name">{app.name}</h2>
        <ButtonOut
          href={offer.install_url}
          target="_blank"
          tone="plain"
          icon="download"
          aria-label={`Установить ${app.name}: ${offer.store}`}
        >
          Установить
        </ButtonOut>
        <p className="muted">{offer.note ?? offer.store}</p>
        <OtherApps choice={choice} onPick={(key) => pick({ ...choice, app: key })} />
      </section>

      <section className="connect-go" aria-label="Подключение">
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
        ) : !link ? (
          <Skeleton rows={2} />
        ) : otherDevice ? (
          <Handoff link={link} to={choice.platform} here={here} />
        ) : (
          <>
            {link.import_url ? (
              <ButtonOut href={link.import_url} icon="plug" wide onClick={() => setPressed((n) => n + 1)}>
                Подключить
              </ButtonOut>
            ) : (
              <Button
                icon="plug"
                wide
                onClick={() => {
                  openManual();
                  setPressed((n) => n + 1);
                }}
              >
                Подключить
              </Button>
            )}
            {pressed > 0 && link.import_url && !manual ? (
              <p className="hint">
                Приложение не открылось? Так бывает во встроенных браузерах.{" "}
                <button type="button" className="text-button" onClick={openManual}>
                  Добавить вручную
                </button>
              </p>
            ) : (
              <p className="hint">Подписка добавится в {app.name}. Приложение должно быть уже установлено.</p>
            )}
          </>
        )}
        {link && pressed > 0 && <Verify key={pressed} {...(ticket ? { ticket } : {})} />}
      </section>

      {link && (
        <More
          label="Добавить вручную"
          className="manual"
          ref={manualRef}
          open={manual}
          onToggle={(event) => setManual(event.currentTarget.open)}
        >
          <Manual app={app} link={link} />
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

function OtherApps({ choice, onPick }: { choice: Choice; onPick: (app: string) => void }) {
  const config = useConfig();
  const offers = offersOf(config, choice.platform);
  const name = useId();
  return (
    <More label="Другие приложения">
      <fieldset className="apps">
        <legend className="sr-only">Приложение</legend>
        {offers.map((o) => (
          <label key={o.app}>
            <input type="radio" name={name} checked={o.app === choice.app} onChange={() => onPick(o.app)} />
            <span className="app">
              <b>{config.apps[o.app]?.name}</b>
              <small>{o.recommended ? "Рекомендуем" : o.foreign_store ? "Нет в российском App Store" : o.store}</small>
            </span>
          </label>
        ))}
      </fieldset>
      {offers.some((o) => o.foreign_store) && (
        <p className="hint">
          {config.region_guide.avoid} <Link to="/help/apple-region">Как сменить страну</Link>
        </p>
      )}
    </More>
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
 * только когда сервер увидел трафик или вход после нажатия.
 */
function Verify({ ticket }: { ticket?: string }) {
  const [since, setSince] = useState<string>();
  const [seen, setSeen] = useState<string>();
  const [late, setLate] = useState(false);
  const box = useRef<HTMLDivElement>(null);
  // Результат может оказаться ниже края экрана: человек вернулся из приложения.
  // biome-ignore lint/correctness/useExhaustiveDependencies: прокрутка — при смене состояния
  useEffect(() => {
    // Без фигурных скобок React принял бы ответ за функцию очистки: в новых
    // браузерах scrollIntoView возвращает Promise.
    box.current?.scrollIntoView({ block: "nearest" });
  }, [seen, late]);

  usePolling(
    async () => {
      const status = await api<{ seen?: string | null; now: string }>("connect/status", ticket ? { ticket } : {});
      if (!since) {
        setSince(status.now);
        return false;
      }
      if (status.seen && Date.parse(status.seen) > Date.parse(since)) {
        setSeen(status.seen);
        return true;
      }
      return false;
    },
    since ? 5000 : 200,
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
      ) : late ? (
        <Notice title="Подключения пока не видно">
          Проверьте, что в приложении выбран сервер и VPN включён, и откройте любой сайт. Не получается&nbsp;—{" "}
          <Link to="/help">напишите нам</Link>, поможем.
        </Notice>
      ) : (
        <Notice tone="wait" title="Ждём подключения">
          Включите VPN в приложении и откройте любой сайт. Серверы сообщают о подключениях раз в минуту&nbsp;— здесь
          появится отметка.
        </Notice>
      )}
    </div>
  );
}
