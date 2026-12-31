import { useEffect, useRef, useState } from "react";
import { useQuery, useRouter } from "../app/router.tsx";
import { useSignedIn } from "../app/session.tsx";
import { House } from "../art/house.tsx";
import { type ApiError, api } from "../lib/api.ts";
import { date, days, moment } from "../lib/format.ts";
import { commandDone, useAction, useLoad } from "../lib/hooks.ts";
import type { Access, Device, DevicesView } from "../lib/types.ts";
import { Button, ButtonLink, Notice } from "../ui/controls.tsx";
import { LinkIdentity } from "../ui/link-identity.tsx";
import { PromoBanner } from "../ui/promo.tsx";

/** Сколько окон горит: по одному на оставшийся день, весь дом — неделя и больше. */
export const litWindows = (a: Access): number =>
  a.state === "trial" || a.state === "active" || a.state === "grace" ? Math.min(7, a.days_left) : 0;

/** /app — есть ли доступ и что делать дальше. */
export function Cabinet() {
  const { account, access, refresh } = useSignedIn();
  const { navigate } = useRouter();
  const wantTrial = useQuery("trial") !== null;
  const [linking, setLinking] = useState(false);
  const heading = useRef<HTMLHeadingElement>(null);

  const trial = useAction(async () => {
    const { id } = await api<{ id: string }>("trial", {});
    await commandDone(id);
    await refresh();
    heading.current?.focus();
  });

  // Человек нажал «Попробовать 7 дней бесплатно» до входа: выполняем это сразу.
  const started = useRef(false);
  useEffect(() => {
    if (!wantTrial || started.current) return;
    started.current = true;
    navigate("/app", { replace: true });
    if (access.trial_available) void trial.act();
  }, [wantTrial, access.trial_available, navigate, trial.act]);

  const active = ["trial", "active", "grace"].includes(access.state);
  const needsTelegram = trial.error?.code === "trial_needs_telegram" && !account.telegram;
  return (
    <main className="page cabinet">
      <div className="cabinet-art">
        <House lit={litWindows(access)} />
      </div>
      <div className="cabinet-main">
        <h1 ref={heading} tabIndex={-1}>
          {active && access.until
            ? `Доступ до ${date(access.until)}`
            : access.until
              ? "Доступ закончился"
              : "Доступа пока нет"}
        </h1>
        <p className="lead">{lead(access)}</p>

        {trial.error && <TrialProblem error={trial.error} onLink={() => setLinking(true)} />}

        <div className="row">
          {active && !access.seen && (
            <ButtonLink to="/app/connect" icon="plug">
              Подключиться
            </ButtonLink>
          )}
          {active && access.seen && (
            <ButtonLink
              to="/app/plans"
              icon="tag"
              tone={access.state === "active" && access.days_left > 7 ? "plain" : "main"}
            >
              {access.state === "trial" ? "Выбрать тариф" : "Продлить"}
            </ButtonLink>
          )}
          {active && access.seen && (
            <ButtonLink to="/app/connect" icon="plug" tone="plain">
              Подключение и ссылка
            </ButtonLink>
          )}
          {active && !access.seen && (
            <ButtonLink to="/app/plans" tone="plain">
              {access.state === "trial" ? "Выбрать тариф" : "Продлить"}
            </ButtonLink>
          )}
          {!active && access.trial_available && !needsTelegram && (
            <Button busy={trial.busy} onClick={() => void trial.act()}>
              Включить 7 дней бесплатно
            </Button>
          )}
          {!active && (
            <ButtonLink to="/app/plans" tone={access.trial_available ? "plain" : "main"}>
              Выбрать тариф
            </ButtonLink>
          )}
        </div>

        {active && (
          <p className="seen" data-on={access.seen ? true : undefined}>
            <span className="seen-light" aria-hidden="true" />
            {access.seen ? `Последнее подключение: ${moment(access.seen)}` : "Подключений ещё не было"}
          </p>
        )}

        <PromoBanner>
          <ButtonLink to="/app/plans" tone="plain">
            К тарифам
          </ButtonLink>
        </PromoBanner>

        <DevicesSummary />

        {!account.telegram && !needsTelegram && (
          <section className="aside">
            <h2>Telegram не привязан</h2>
            <p>Привяжите его, чтобы видеть этот же аккаунт в боте и получать там напоминания о сроке.</p>
            <Button tone="plain" icon="plane" onClick={() => setLinking(true)}>
              Привязать Telegram
            </Button>
          </section>
        )}
        {account.telegram && !account.email && (
          <section className="aside">
            <h2>Почта не привязана</h2>
            <p>С ней можно войти, даже если Telegram недоступен.</p>
            <ButtonLink to="/app/settings" tone="plain" icon="mail">
              Привязать почту
            </ButtonLink>
          </section>
        )}
      </div>
      <LinkIdentity
        kind="telegram"
        open={linking}
        onClose={() => setLinking(false)}
        onLinked={() => {
          // Пробный период ждал только подтверждения через Telegram.
          if (trial.error?.code === "trial_needs_telegram") void trial.act();
        }}
      />
    </main>
  );
}

/** Сколько устройств подключено и кому не хватило места. */
function DevicesSummary() {
  const { data } = useLoad<DevicesView>("devices");
  if (!data || (!data.live && data.devices.length === 0)) return null;
  const count = (status: Device["status"]) => data.devices.filter((d) => d.status === status).length;
  const active = count("active");
  const waiting = count("waiting");
  return (
    <section className="aside">
      <h2>Устройства</h2>
      <p>
        {data.enforced ? `Подключено ${active} из\u00a0${data.limit}.` : `Подключено: ${active}.`}
        {waiting > 0 && ` Без доступа: ${waiting}.`}
      </p>
      <ButtonLink to="/app/devices" tone="plain" icon="phone">
        Управлять устройствами
      </ButtonLink>
    </section>
  );
}

function lead(a: Access): string {
  const left = `Осталось ${days(a.days_left)}.`;
  switch (a.state) {
    case "trial":
      return `Идёт пробный период. ${left} Если оплатить раньше, эти дни не сгорят.`;
    case "active":
      return `Подписка оплачена. ${left} Автосписаний нет.`;
    case "grace":
      return `Срок подписки прошёл, но доступ ещё сохраняется. ${left}`;
    default:
      if (a.trial_available) return "Включите пробный период: 7 дней, без карты и без автосписаний.";
      return a.until
        ? `Он действовал до ${date(a.until)}. Выберите тариф, чтобы продолжить.`
        : "Выберите тариф, чтобы начать.";
  }
}

function TrialProblem({ error, onLink }: { error: ApiError; onLink: () => void }) {
  if (error.code === "trial_needs_telegram") {
    return (
      <Notice
        title="Нужно подтверждение через Telegram"
        action={
          <Button icon="plane" onClick={onLink}>
            Привязать Telegram
          </Button>
        }
      >
        {error.message}
      </Notice>
    );
  }
  return <Notice tone="error">{error.message}</Notice>;
}
