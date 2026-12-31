import { date, days, moment } from "../lib/format.ts";
import { useLoad } from "../lib/hooks.ts";
import type { HistoryItem, OrderState } from "../lib/types.ts";
import { ButtonLink, LoadError, Notice, Skeleton } from "../ui/controls.tsx";

const states: Record<OrderState, string> = {
  preparing: "Создаётся",
  awaiting: "Ждёт оплаты",
  paid: "Оплачено",
  canceled: "Отменён",
  expired: "Срок счёта истёк",
  failed: "Счёт не создан",
  unavailable: "Недоступно",
  review: "Проверяет поддержка",
  refunded: "Возвращён",
};

const providers: Record<string, string> = { platega: "Platega", yookassa: "ЮKassa", cryptobot: "CryptoBot" };

const grants: Record<string, string> = {
  trial: "Пробный период",
  referral: "За приглашённого друга",
  admin: "Подарок от House VPN",
  promo: "Бонус за покупку",
};

/** /app/history — все операции аккаунта, в том числе из бота. */
export function History() {
  const { data, error, reload } = useLoad<{ items: HistoryItem[] | null }>("history");
  const items = data?.items ?? [];
  return (
    <main className="page narrow">
      <h1>История</h1>
      {error ? (
        <LoadError error={error} retry={reload} />
      ) : !data ? (
        <Skeleton rows={5} />
      ) : items.length === 0 ? (
        <Notice title="Операций пока нет" action={<ButtonLink to="/app">В кабинет</ButtonLink>}>
          Здесь появятся пробный период, оплаты и дни за друзей&nbsp;— с сайта и из бота.
        </Notice>
      ) : (
        <ul className="history">
          {items.map((item) => (
            <li key={`${item.kind}-${item.at}-${item.order_id ?? item.source}`}>
              <Row item={item} />
            </li>
          ))}
        </ul>
      )}
    </main>
  );
}

function Row({ item }: { item: HistoryItem }) {
  if (item.kind === "grant") {
    return (
      <>
        <h2>{grants[item.source ?? ""] ?? "Начисление"}</h2>
        <p className="history-sum">+{days(item.days)}</p>
        <p className="muted">
          {moment(item.at)}
          {item.until && `, доступ до ${date(item.until)}`}
        </p>
      </>
    );
  }
  const state = item.state ?? "review";
  return (
    <>
      <h2>{item.kind === "devices" ? "Место для устройства" : `Подписка на ${days(item.days)}`}</h2>
      {item.amount_rub && <p className="history-sum">{item.amount_rub}&nbsp;₽</p>}
      <p className="muted">
        {moment(item.at)}, {providers[item.provider ?? ""] ?? item.provider}, {item.channel === "web" ? "сайт" : "бот"}
        {item.places !== undefined && <>, мест для устройств: {item.places}</>}
      </p>
      <p className="state" data-state={state}>
        {states[state]}
      </p>
      {item.order_id && (
        <ButtonLink to={`/app/pay/${item.order_id}`} tone="plain">
          Продолжить оплату
        </ButtonLink>
      )}
    </>
  );
}
