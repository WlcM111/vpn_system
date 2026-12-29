import { useEffect, useState } from "react";
import { useRouter } from "../app/router.tsx";
import { useSession, useSignedIn } from "../app/session.tsx";
import { type ApiError, api } from "../lib/api.ts";
import { commandDone, stash, useAction } from "../lib/hooks.ts";
import type { ConnectLink } from "../lib/types.ts";
import { type Choice, ConnectFlow } from "../ui/connect-flow.tsx";
import { Button, ButtonLink, Dialog, Notice, Skeleton } from "../ui/controls.tsx";

/** /connect — страница кнопки «Подключить» в боте. */
export function TicketConnect() {
  const { navigate } = useRouter();
  const { me } = useSession();
  const [ticket, setTicket] = useState<string | null>();
  const [auto, setAuto] = useState(false);
  const [start, setStart] = useState<Choice>();
  const [error, setError] = useState<ApiError | null>(null);

  useEffect(() => {
    const hash = new URLSearchParams(window.location.hash.slice(1));
    const fresh = hash.get("t");
    // Билет сразу убирается из адреса: его не сохранит история и не увидит
    // тот, кому пришлют снимок экрана. На время вкладки он остаётся, чтобы
    // страница пережила перезагрузку.
    if (fresh) {
      window.history.replaceState(null, "", window.location.pathname);
      stash.set("ticket", fresh);
      // Кнопку «Подключить» человек уже нажал в боте. С QR-кода («other») он
      // приходит на новое устройство, где приложения может ещё не быть.
      setAuto(!hash.has("other"));
    }
    setTicket(fresh ?? stash.get<string>("ticket"));
  }, []);

  useEffect(() => {
    if (!ticket) return;
    const stop = new AbortController();
    api<ConnectLink>("connect/open", { ticket }, stop.signal).then(
      (link) => setStart({ platform: link.platform, app: link.app }),
      (e: ApiError) => {
        if (stop.signal.aborted) return;
        if (e.code === "ticket_expired") stash.set("ticket", null);
        setError(e);
      },
    );
    return () => stop.abort();
  }, [ticket]);

  // Открыли адрес напрямую, но человек уже вошёл.
  useEffect(() => {
    if (ticket === null && me?.signed_in) navigate("/app/connect", { replace: true });
  }, [ticket, me, navigate]);

  return (
    <main className="page narrow">
      <h1>Подключение</h1>
      {error ? (
        <Notice
          tone="error"
          title={error.code === "no_access" ? "Доступ закончился" : "Кнопка не сработала"}
          action={
            error.code === "no_access" ? (
              <ButtonLink to="/login?next=/app/plans">Войти и выбрать тариф</ButtonLink>
            ) : (
              <ButtonLink to="/login?next=/app/connect">Войти на сайт</ButtonLink>
            )
          }
        >
          {error.message}
        </Notice>
      ) : ticket === null && me && !me.signed_in ? (
        <Notice title="Чья это подписка?" action={<ButtonLink to="/login?next=/app/connect">Войти</ButtonLink>}>
          Откройте эту страницу кнопкой «Подключить» в боте&nbsp;— или войдите на сайт.
        </Notice>
      ) : ticket && start ? (
        <ConnectFlow ticket={ticket} start={start} auto={auto} onError={setError} />
      ) : (
        <Skeleton rows={5} />
      )}
    </main>
  );
}

/** /app/connect — подключение из кабинета. */
export function CabinetConnect() {
  const { access } = useSignedIn();
  const [version, setVersion] = useState(0);
  const active = ["trial", "active", "grace"].includes(access.state);
  return (
    <main className="page narrow">
      <h1>Подключение</h1>
      {active ? (
        <>
          <ConnectFlow key={version} />
          <RotateLink onDone={() => setVersion((v) => v + 1)} />
        </>
      ) : (
        <Notice
          title="Сначала нужен доступ"
          action={
            access.trial_available ? (
              <ButtonLink to="/app">Включить пробный период</ButtonLink>
            ) : (
              <ButtonLink to="/app/plans">Выбрать тариф</ButtonLink>
            )
          }
        >
          Ссылка для подключения появится, как только доступ будет включён.
        </Notice>
      )}
    </main>
  );
}

/** Перевыпуск ссылки: прежняя сразу перестаёт работать. */
function RotateLink({ onDone }: { onDone: () => void }) {
  const [open, setOpen] = useState(false);
  const [done, setDone] = useState(false);
  const rotate = useAction(async () => {
    const { id } = await api<{ id: string }>("access/rotate", {});
    await commandDone(id);
    setOpen(false);
    setDone(true);
    onDone();
  });
  return (
    <section className="aside">
      <h2>Ссылка попала к чужому?</h2>
      <p>Выпустите новую. Прежняя сразу перестанет работать, и приложение нужно будет подключить заново.</p>
      {done && <Notice tone="good">Новая ссылка готова. Подключите приложение ещё раз.</Notice>}
      <Button tone="plain" icon="refresh" onClick={() => setOpen(true)}>
        Выпустить новую ссылку
      </Button>
      <Dialog title="Выпустить новую ссылку?" open={open} onClose={() => setOpen(false)}>
        <p>
          VPN отключится на всех устройствах, где добавлена прежняя ссылка. Подключить их можно будет на этой странице.
        </p>
        {rotate.error && <Notice tone="error">{rotate.error.message}</Notice>}
        <div className="row">
          <Button busy={rotate.busy} onClick={() => void rotate.act()}>
            Выпустить новую
          </Button>
          <Button tone="quiet" onClick={() => setOpen(false)}>
            Оставить прежнюю
          </Button>
        </div>
      </Dialog>
    </section>
  );
}
