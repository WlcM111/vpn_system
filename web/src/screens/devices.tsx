import { type ReactNode, useRef, useState } from "react";
import { useRouter } from "../app/router.tsx";
import { useSignedIn } from "../app/session.tsx";
import { api } from "../lib/api.ts";
import { date, moment, plural } from "../lib/format.ts";
import { useAction, useLoad } from "../lib/hooks.ts";
import type { Device, DevicesView } from "../lib/types.ts";
import { Button, ButtonLink, Dialog, LoadError, More, Notice, Skeleton } from "../ui/controls.tsx";
import { Icon } from "../ui/icons.tsx";

export const devicesCount = (n: number): string => `${n}\u00a0${plural(n, "устройство", "устройства", "устройств")}`;

type Question = { kind: "remove"; device: Device } | { kind: "shared" } | { kind: "less" };

/** Счёт за место: создаёт заказ и открывает страницу ожидания, как у тарифа. */
function usePlaceCheckout() {
  const { navigate } = useRouter();
  return useAction(async (extend: boolean) => {
    const { id } = await api<{ id: string }>("devices/checkout", { extend });
    navigate(`/app/pay/${id}?go`);
  });
}

/**
 * /app/devices — какие устройства в подписке и сколько их может быть.
 *
 * Два действия похожи, а значат разное, и страница держит их порознь: «убрать
 * устройство» освобождает место, цена прежняя; «уменьшить» — мест становится
 * меньше, и следующая оплата дешевле.
 */
export function Devices() {
  const { account } = useSignedIn();
  const { data, error, reload } = useLoad<DevicesView>("devices");
  const [changed, setChanged] = useState<DevicesView>();
  const [asking, setAsking] = useState<Question>();
  const [done, setDone] = useState<{ text: ReactNode; undo?: Device }>();
  const heading = useRef<HTMLHeadingElement>(null);
  const checkout = usePlaceCheckout();
  const view = changed ?? data;

  const change = useAction(async (path: string, body: object, result: { text: ReactNode; undo?: Device }) => {
    setDone(undefined);
    try {
      setChanged(await api<DevicesView>(path, body));
      setDone(result);
    } catch (e) {
      // Список на экране устарел: показываем нынешний вместе с объяснением.
      setChanged(undefined);
      reload();
      throw e;
    } finally {
      setAsking(undefined);
      heading.current?.focus();
    }
  });
  const restore = (d: Device) =>
    void change.act(
      "devices/restore",
      { id: d.id },
      {
        text: `${d.name} снова в подписке. Откройте на нём приложение и обновите подписку: ключи новые.`,
      },
    );

  const active = view?.devices.filter((d) => d.status === "active") ?? [];
  const waiting = view?.devices.filter((d) => d.status === "waiting") ?? [];
  const removed = view?.devices.filter((d) => d.status === "blocked") ?? [];
  const problem = change.error ?? checkout.error;
  return (
    <main className="page narrow">
      <h1 ref={heading} tabIndex={-1}>
        Устройства
      </h1>
      {error && !view ? (
        <LoadError error={error} retry={reload} />
      ) : !view ? (
        <Skeleton rows={5} />
      ) : (
        <>
          <Slots view={view} taken={active.length} />
          {done && (
            <Notice
              tone="good"
              action={
                done.undo && (
                  <Button tone="plain" busy={change.busy} onClick={() => done.undo && restore(done.undo)}>
                    Вернуть
                  </Button>
                )
              }
            >
              {done.text}
            </Notice>
          )}
          {problem && <Notice tone="error">{problem.message}</Notice>}
          {view.shared && (
            <Notice
              title="Одно из устройств ещё на прежнем общем ключе"
              action={
                <Button tone="plain" onClick={() => setAsking({ kind: "shared" })}>
                  Отключить общий ключ
                </Button>
              }
            >
              Обновите в нём подписку до {date(view.shared.until)}&nbsp;— и оно появится в этом списке. Потом общий ключ
              перестанет работать.
            </Notice>
          )}

          {active.length > 0 && (
            <section className="block">
              <h2>Подключены</h2>
              <ul>
                {active.map((d) => (
                  <Row
                    key={d.id}
                    device={d}
                    busy={change.busy}
                    onRemove={() => setAsking({ kind: "remove", device: d })}
                  >
                    На связи {moment(d.used)}
                    {d.added && <>, добавлено {date(d.added)}</>}
                  </Row>
                ))}
              </ul>
            </section>
          )}
          {waiting.length > 0 && (
            <section className="block">
              <h2>Без доступа</h2>
              <ul>
                {waiting.map((d) => (
                  <Row
                    key={d.id}
                    device={d}
                    busy={change.busy}
                    onRemove={() => setAsking({ kind: "remove", device: d })}
                  >
                    {why(d, view)}
                  </Row>
                ))}
              </ul>
            </section>
          )}

          <Count
            view={view}
            busy={checkout.busy || change.busy}
            onAdd={(extend) => void checkout.act(extend)}
            onLess={() => setAsking({ kind: "less" })}
            onKeep={() =>
              void change.act("devices/renewal", { renew: true }, { text: "Место снова войдёт в следующую оплату." })
            }
          />

          {removed.length > 0 && (
            <More label={`Убранные: ${removed.length}`} className="removed">
              <ul>
                {removed.map((d) => (
                  <li key={d.id} className="device-row">
                    <About device={d}>Последний раз на связи {moment(d.used)}</About>
                    <Button
                      tone="plain"
                      busy={change.busy}
                      aria-label={`Вернуть устройство: ${d.name}, код ${d.code ?? "нет"}`}
                      onClick={() => restore(d)}
                    >
                      Вернуть
                    </Button>
                  </li>
                ))}
              </ul>
            </More>
          )}
        </>
      )}
      {view && (
        <Ask
          question={asking}
          view={view}
          taken={active.length}
          busy={change.busy}
          telegram={Boolean(account.telegram)}
          onClose={() => setAsking(undefined)}
          onRemove={(id, device) =>
            void change.act(
              "devices/disconnect",
              { id },
              device
                ? {
                    text:
                      device.status === "active"
                        ? `${device.name}: убрано из подписки. Место свободно, цена не изменилась.`
                        : `${device.name}: убрано из списка.`,
                    undo: device,
                  }
                : { text: "Общий ключ отключён. Обновите подписку на каждом своём устройстве." },
            )
          }
          onLess={() =>
            void change.act(
              "devices/renewal",
              { renew: false },
              { text: "Готово: в следующую оплату войдёт на одно место меньше." },
            )
          }
        />
      )}
    </main>
  );
}

/** Почему устройство без доступа. Место могло появиться позже отказа. */
function why(d: Device, view: DevicesView): string {
  if (d.reason === "trial_used") return "Пробный период на этом устройстве уже был. Оно подключится после оплаты.";
  if (d.reason === "rotated") return "Ссылка перевыпущена. Добавьте на нём новую.";
  if (view.free > 0) return "Место для него есть: обновите на нём подписку.";
  return "Не хватило места. Уберите другое устройство или добавьте место.";
}

/** Окна дома: каждое — место под устройство, горящее занято. */
function Slots({ view, taken }: { view: DevicesView; taken: number }) {
  const lead = !view.live
    ? `Подписка сейчас не действует. ${devicesCount(view.included)} входит в\u00a0любой тариф.`
    : !view.enforced
      ? `Подключено: ${taken}. Число устройств сейчас не ограничено.`
      : `Подключено ${taken} из\u00a0${view.limit}. ${
          view.free > 0
            ? "Новое устройство займёт место само, когда вы добавите на\u00a0нём подписку."
            : "Свободных мест нет."
        }`;
  return (
    <>
      <p className="lead">{lead}</p>
      {view.live && view.enforced && view.limit <= 15 && (
        <p className="slots" aria-hidden="true">
          {Array.from({ length: view.limit }, (_, i) => (
            <i
              // biome-ignore lint/suspicious/noArrayIndexKey: одинаковые окна
              key={i}
              data-lit={i < taken || undefined}
              data-extra={i >= view.included || undefined}
            />
          ))}
        </p>
      )}
    </>
  );
}

function About({ device, children }: { device: Device; children: ReactNode }) {
  return (
    <>
      <Icon name={device.phone ? "phone" : "desktop"} />
      <div className="device-about">
        <h3 className="device-name">{device.name}</h3>
        <p className="muted">
          {[device.details, device.code && `код ${device.code}`].filter(Boolean).join(", ")}
          <br />
          {children}
        </p>
      </div>
    </>
  );
}

function Row({
  device,
  busy,
  onRemove,
  children,
}: {
  device: Device;
  busy: boolean;
  onRemove: () => void;
  children: ReactNode;
}) {
  return (
    <li className="device-row">
      <About device={device}>{children}</About>
      <Button
        tone="plain"
        busy={busy}
        aria-label={`Убрать устройство: ${device.name}, код ${device.code ?? "нет"}`}
        onClick={onRemove}
      >
        Убрать устройство
      </Button>
    </li>
  );
}

/** Сколько мест в подписке: добавить, продлить, уменьшить. */
function Count({
  view,
  busy,
  onAdd,
  onLess,
  onKeep,
}: {
  view: DevicesView;
  busy: boolean;
  onAdd: (extend: boolean) => void;
  onLess: () => void;
  onKeep: () => void;
}) {
  if (!view.enforced) return null;
  const { add, extend, extra, renewing, leaving } = view;
  return (
    <section className="block">
      <h2>Сколько устройств в подписке</h2>
      <p>
        {devicesCount(view.included)} входит в&nbsp;тариф. Каждое сверх этого&nbsp;— +{view.rate}.
        {extra > 0 && view.extra_until && (
          <>
            {" "}
            Сейчас мест сверх тарифа: {extra}, оплачены до&nbsp;{date(view.extra_until)}.
          </>
        )}
        {(renewing > 0 || leaving > 0) && <> В&nbsp;следующую оплату войдёт: {renewing}.</>}
      </p>
      {extend && (
        <Notice
          tone="wait"
          title="Места кончаются раньше подписки"
          action={
            <Button tone="plain" busy={busy} onClick={() => onAdd(true)}>
              Продлить за {extend.rub}&nbsp;₽
            </Button>
          }
        >
          Продлите их до&nbsp;{date(extend.until)}, чтобы все устройства остались подключены.
        </Notice>
      )}
      {add ? (
        <>
          <p className="muted">
            Ещё одно место&nbsp;— до конца подписки, {date(add.until)}: {add.rub}&nbsp;₽.
          </p>
          <div className="row">
            <Button icon="plus" busy={busy} tone={view.free > 0 ? "plain" : "main"} onClick={() => onAdd(false)}>
              Добавить место, {add.rub}&nbsp;₽
            </Button>
            {renewing > 0 && (
              <Button tone="plain" busy={busy} onClick={onLess}>
                Уменьшить на одно
              </Button>
            )}
            {leaving > 0 && (
              <Button tone="quiet" busy={busy} onClick={onKeep}>
                Вернуть место
              </Button>
            )}
          </div>
        </>
      ) : (
        <>
          <p className="muted">{refusal(view.add_refusal)}</p>
          <div className="row">
            {view.add_refusal !== "max" && (
              <ButtonLink to="/app/plans" tone="plain" icon="tag">
                Выбрать тариф
              </ButtonLink>
            )}
            {renewing > 0 && (
              <Button tone="plain" busy={busy} onClick={onLess}>
                Уменьшить на одно
              </Button>
            )}
            {leaving > 0 && (
              <Button tone="quiet" busy={busy} onClick={onKeep}>
                Вернуть место
              </Button>
            )}
          </div>
        </>
      )}
    </section>
  );
}

function refusal(reason: DevicesView["add_refusal"]): string {
  switch (reason) {
    case "trial":
      return "В пробный период места не добавляются: сначала оплатите тариф, оставшиеся дни не сгорят.";
    case "grace":
      return "Последнее продление не прошло. Сначала оплатите подписку, а потом добавляйте место.";
    case "max":
      return "Это наибольшее число мест. Чтобы подключить новое устройство, уберите одно из прежних.";
    default:
      return "Места добавляются к действующей платной подписке.";
  }
}

/** Вопрос перед действием: что именно произойдёт и что останется прежним. */
function Ask({
  question,
  view,
  taken,
  busy,
  telegram,
  onClose,
  onRemove,
  onLess,
}: {
  question: Question | undefined;
  view: DevicesView;
  taken: number;
  busy: boolean;
  telegram: boolean;
  onClose: () => void;
  onRemove: (id: number, device?: Device) => void;
  onLess: () => void;
}) {
  const shown = useRef(question);
  if (question) shown.current = question;
  const q = shown.current;
  const title =
    q?.kind === "less"
      ? "Уменьшить число устройств?"
      : q?.kind === "shared"
        ? "Отключить общий ключ?"
        : "Убрать устройство?";
  return (
    <Dialog title={title} open={question !== undefined} onClose={onClose}>
      {q?.kind === "remove" && (
        <>
          <p>
            <b>{q.device.name}</b>
            {q.device.details && <>, {q.device.details}</>}
            {q.device.code && <>, код {q.device.code}</>}.
          </p>
          <p>
            {q.device.status === "active"
              ? "VPN на нём перестанет работать, а место сможет занять другое ваше устройство. Цена подписки не изменится."
              : "Доступа у него сейчас нет. Если убрать, оно не займёт место и тогда, когда место появится."}
          </p>
          <Answer
            yes="Убрать устройство"
            no="Оставить"
            busy={busy}
            onYes={() => onRemove(q.device.id, q.device)}
            onNo={onClose}
          />
        </>
      )}
      {q?.kind === "shared" && view.shared && (
        <>
          <p>
            VPN отключится на всех устройствах, где подписка давно не обновлялась. Каждое получит свой ключ, когда вы
            обновите в&nbsp;нём подписку.
          </p>
          <Answer
            yes="Отключить общий ключ"
            no="Оставить пока"
            busy={busy}
            onYes={() => view.shared && onRemove(view.shared.id)}
            onNo={onClose}
          />
        </>
      )}
      {q?.kind === "less" && (
        <>
          <p>
            В&nbsp;следующую оплату войдёт на одно место меньше: оно стоит {view.rate}.
            {view.extra_until && <> До&nbsp;{date(view.extra_until)} место остаётся вашим&nbsp;— оно уже оплачено.</>}
          </p>
          {taken >= view.limit && (
            <p>
              Сейчас заняты все места. Когда это закончится, без доступа останется устройство, добавленное последним.
              Другое можно убрать самому заранее{telegram && "; бот предупредит, когда место закончится"}.
            </p>
          )}
          <Answer yes="Уменьшить на одно" no="Оставить как есть" busy={busy} onYes={onLess} onNo={onClose} />
        </>
      )}
    </Dialog>
  );
}

function Answer({
  yes,
  no,
  busy,
  onYes,
  onNo,
}: {
  yes: string;
  no: string;
  busy: boolean;
  onYes: () => void;
  onNo: () => void;
}) {
  return (
    <div className="row">
      <Button busy={busy} onClick={onYes}>
        {yes}
      </Button>
      <Button tone="quiet" onClick={onNo}>
        {no}
      </Button>
    </div>
  );
}
