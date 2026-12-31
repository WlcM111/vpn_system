import { useState } from "react";
import { useConfig } from "../app/data.tsx";
import { useSignedIn } from "../app/session.tsx";
import { api } from "../lib/api.ts";
import { date, plural } from "../lib/format.ts";
import { commandDone, useAction, useLoad } from "../lib/hooks.ts";
import type { Friends as FriendsData } from "../lib/types.ts";
import { Button, CopyButton, LoadError, Notice, Skeleton } from "../ui/controls.tsx";

const months = (n: number) => `${n}\u00a0${plural(n, "месяц", "месяца", "месяцев")}`;

/** /app/friends — приглашения и бесплатные месяцы. */
export function Friends() {
  const { friend_rule } = useConfig();
  const { refresh } = useSignedIn();
  const { data, error, reload } = useLoad<FriendsData>("friends");
  const [until, setUntil] = useState<string>();
  const redeem = useAction(async () => {
    const { id } = await api<{ id: string }>("friends/redeem", {});
    await commandDone(id);
    const me = await refresh();
    if (me?.signed_in && me.access.until) setUntil(me.access.until);
    reload();
  });
  return (
    <main className="page narrow">
      <h1>Друзья</h1>
      {error && !data ? (
        <LoadError error={error} retry={reload} />
      ) : !data ? (
        <Skeleton rows={4} />
      ) : (
        <>
          <p className="lead">{friend_rule}</p>
          <p>
            Считаются друзья со своими устройствами: если телефон друга уже был в вашей подписке, приглашение не
            засчитается.
          </p>
          <dl className="counts">
            <div>
              <dt>Оплатили по вашей ссылке</dt>
              <dd>{data.invited}</dd>
            </div>
            <div>
              <dt>Можно получить</dt>
              <dd>{months(data.available_months)}</dd>
            </div>
          </dl>
          {until && <Notice tone="good">Месяцы начислены. Доступ действует до {date(until)}.</Notice>}
          {redeem.error && <Notice tone="error">{redeem.error.message}</Notice>}
          {data.available_months > 0 && (
            <Button icon="gift" busy={redeem.busy} onClick={() => void redeem.act()}>
              Получить {months(data.available_months)}
            </Button>
          )}
          <Invite title="Ссылка на сайт" url={data.site_url} />
          <Invite title="Ссылка на бота" url={data.bot_url} />
        </>
      )}
    </main>
  );
}

function Invite({ title, url }: { title: string; url: string }) {
  const [shareable] = useState(() => typeof navigator.share === "function");
  return (
    <section className="aside">
      <h2>{title}</h2>
      <p className="break mono">{url}</p>
      <div className="row">
        <CopyButton text={url}>Скопировать</CopyButton>
        {shareable && (
          <Button
            tone="plain"
            icon="share"
            onClick={() => {
              // Человек закрыл окно выбора — это не ошибка.
              void navigator.share({ title: "House VPN", url }).catch(() => undefined);
            }}
          >
            Поделиться
          </Button>
        )}
      </div>
    </section>
  );
}
