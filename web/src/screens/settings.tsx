import { useId, useState } from "react";
import { useConfig } from "../app/data.tsx";
import { Link, useRouter } from "../app/router.tsx";
import { useSession, useSignedIn } from "../app/session.tsx";
import { api } from "../lib/api.ts";
import { moment } from "../lib/format.ts";
import { useAction, useLoad } from "../lib/hooks.ts";
import type { ChallengeKind, SessionInfo } from "../lib/types.ts";
import { Button, LoadError, Notice, Skeleton } from "../ui/controls.tsx";
import { Icon } from "../ui/icons.tsx";
import { LinkIdentity } from "../ui/link-identity.tsx";

/** /app/settings — способы входа, подсказки бота, сеансы. */
export function Settings() {
  const { account } = useSignedIn();
  const [linking, setLinking] = useState<ChallengeKind>("telegram");
  const [open, setOpen] = useState(false);
  const [linked, setLinked] = useState<ChallengeKind>();
  const start = (kind: ChallengeKind) => {
    setLinking(kind);
    setLinked(undefined);
    setOpen(true);
  };
  return (
    <main className="page narrow">
      <h1>Настройки</h1>
      <section className="block">
        <h2>Способы входа</h2>
        {linked && (
          <Notice tone="good">
            {linked === "email"
              ? "Почта привязана: по ней можно входить в этот аккаунт."
              : "Telegram привязан: этот же аккаунт открыт в боте."}
          </Notice>
        )}
        <div className="setting">
          <div>
            <h3>Почта</h3>
            <p className="break">{account.email ?? "Не привязана"}</p>
          </div>
          {!account.email && (
            <Button tone="plain" onClick={() => start("email")}>
              Привязать почту
            </Button>
          )}
        </div>
        <div className="setting">
          <div>
            <h3>Telegram</h3>
            <p className="break">
              {account.telegram
                ? account.telegram.username
                  ? `@${account.telegram.username}`
                  : account.telegram.name || "Привязан, без имени пользователя"
                : "Не привязан"}
            </p>
          </div>
          {!account.telegram && (
            <Button tone="plain" onClick={() => start("telegram")}>
              Привязать Telegram
            </Button>
          )}
        </div>
      </section>
      <Tips />
      <Sessions />
      <Footer />
      <LinkIdentity kind={linking} open={open} onClose={() => setOpen(false)} onLinked={() => setLinked(linking)} />
    </main>
  );
}

function Tips() {
  const { account, refresh } = useSignedIn();
  const { bot } = useConfig();
  const about = useId();
  const [value, setValue] = useState(account.tips);
  const save = useAction(async (enabled: boolean) => {
    setValue(enabled);
    try {
      await api("settings/tips", { enabled });
      await refresh();
    } catch (e) {
      setValue(!enabled);
      throw e;
    }
  });
  return (
    <section className="block">
      <h2>Подсказки в Telegram</h2>
      <label className="toggle">
        <input
          type="checkbox"
          // biome-ignore lint/a11y/useAriaPropsForRole: состояние даёт сам флажок, aria-checked рядом с ним запрещён
          role="switch"
          checked={value && Boolean(account.telegram)}
          disabled={!account.telegram}
          aria-describedby={about}
          onChange={(e) => void save.act(e.target.checked)}
        />
        <span className="toggle-track" aria-hidden="true" />
        <span>Помощь с подключением и советы в пробный период</span>
      </label>
      <p className="muted" id={about}>
        {account.telegram
          ? `Присылает @${bot}, не больше трёх сообщений. О сроке подписки и оплате бот пишет всегда.`
          : "Подсказки присылает бот. Привяжите Telegram, чтобы их получать."}
      </p>
      {save.error && <Notice tone="error">{save.error.message}</Notice>}
    </section>
  );
}

function Sessions() {
  const { data, error, reload } = useLoad<{ sessions: SessionInfo[] }>("sessions");
  const revoke = useAction(async (id: number) => {
    await api("sessions/revoke", { id });
    reload();
  });
  const others = data?.sessions.filter((s) => !s.current) ?? [];
  return (
    <section className="block">
      <h2>Где вы вошли</h2>
      {error ? (
        <LoadError error={error} retry={reload} />
      ) : !data ? (
        <Skeleton rows={2} />
      ) : (
        <ul className="sessions">
          {data.sessions.map((s) => (
            <li key={s.id} className="setting">
              <div>
                <h3>{s.label}</h3>
                <p className="muted">{s.current ? "Это устройство" : `Был активен ${moment(s.last_seen)}`}</p>
              </div>
              {!s.current && (
                <Button
                  tone="quiet"
                  busy={revoke.busy}
                  aria-label={`Завершить сеанс: ${s.label}, ${moment(s.last_seen)}`}
                  onClick={() => void revoke.act(s.id)}
                >
                  Завершить
                </Button>
              )}
            </li>
          ))}
        </ul>
      )}
      {revoke.error && <Notice tone="error">{revoke.error.message}</Notice>}
      {others.length > 1 && (
        <Button tone="plain" busy={revoke.busy} onClick={() => void revoke.act(0)}>
          Завершить остальные
        </Button>
      )}
    </section>
  );
}

function Footer() {
  const { refresh } = useSession();
  const { navigate } = useRouter();
  const { legal } = useConfig();
  const exit = useAction(async () => {
    await api("auth/logout", {});
    navigate("/", { replace: true });
    await refresh();
  });
  return (
    <section className="block">
      <h2>Помощь и документы</h2>
      <ul className="links">
        {[
          { to: "/app/devices", title: "Устройства в подписке" },
          { to: "/help", title: "Помощь и поддержка" },
          { to: "/app/history", title: "История операций" },
          ...legal.map((d) => ({ to: `/legal/${d.key}`, title: d.title })),
        ].map((x) => (
          <li key={x.to}>
            <Link to={x.to}>
              {x.title}
              <Icon name="chevron" />
            </Link>
          </li>
        ))}
      </ul>
      {exit.error && <Notice tone="error">{exit.error.message}</Notice>}
      <Button tone="plain" icon="exit" busy={exit.busy} onClick={() => void exit.act()}>
        Выйти из аккаунта
      </Button>
    </section>
  );
}
