import { useCallback, useEffect, useRef, useState } from "react";
import { useQuery, useRouter } from "../app/router.tsx";
import { useSignedIn } from "../app/session.tsx";
import { type ApiError, api, asApiError } from "../lib/api.ts";
import { date, days, deadline } from "../lib/format.ts";
import { usePolling } from "../lib/hooks.ts";
import type { Checkout } from "../lib/types.ts";
import { Button, ButtonLink, ButtonOut, LoadError, Notice, Skeleton } from "../ui/controls.tsx";
import { useCheckout } from "./plans.tsx";

/**
 * /app/pay/<заказ> — страница заказа. Сюда же возвращает Platega. Возврат
 * ничего не подтверждает: страница показывает то, что проверил сервер.
 */
export function Pay() {
  const { path, navigate } = useRouter();
  const id = path.split("/")[3] ?? "";
  const go = useQuery("go") !== null;
  const { access, refresh } = useSignedIn();
  const [order, setOrder] = useState<Checkout>();
  const [error, setError] = useState<ApiError | null>(null);
  const [leaving, setLeaving] = useState(false);
  const redirect = useRef(go);
  const again = useCheckout();

  const load = useCallback(async (): Promise<boolean> => {
    const next = await api<Checkout>(`checkout/${id}`);
    setOrder(next);
    setError(null);
    if (next.state === "awaiting" && next.pay_url && redirect.current) {
      // Человек только что нажал «Оплатить» — ведём сразу. Адрес меняется,
      // чтобы возврат назад не отправил к оплате ещё раз.
      redirect.current = false;
      setLeaving(true);
      navigate(`/app/pay/${id}`, { replace: true });
      window.location.assign(next.pay_url);
      return false;
    }
    if (next.state === "paid" && next.applied) {
      await refresh();
      return true;
    }
    return !["preparing", "awaiting", "paid"].includes(next.state);
  }, [id, navigate, refresh]);

  const first = useCallback(() => {
    load().catch((e: unknown) => setError(asApiError(e)));
  }, [load]);
  useEffect(first, [first]);
  // Страница восстановлена из памяти браузера кнопкой «Назад».
  useEffect(() => {
    const shown = (event: PageTransitionEvent) => {
      if (!event.persisted) return;
      setLeaving(false);
      first();
    };
    window.addEventListener("pageshow", shown);
    return () => window.removeEventListener("pageshow", shown);
  }, [first]);

  const finished = order && (order.applied || !["preparing", "awaiting", "paid"].includes(order.state));
  usePolling(load, order?.state === "preparing" ? 1000 : 3000, Boolean(order) && !finished);

  const retry = order?.plan_code ? (
    <Button busy={again.busy} onClick={() => void again.act(order.plan_code ?? "")}>
      Попробовать ещё раз
    </Button>
  ) : (
    <ButtonLink to="/app/plans">Вернуться к тарифам</ButtonLink>
  );

  return (
    <main className="page narrow pay">
      <h1>Оплата</h1>
      {order?.days && order.amount_rub && (
        <p className="pay-sum">
          {order.amount_rub}&nbsp;₽ <span>за {days(order.days)}</span>
        </p>
      )}
      {order?.bonus_days && <p className="pay-bonus">+{days(order.bonus_days)} в&nbsp;подарок по акции</p>}
      {error && !order ? (
        error.code === "not_found" ? (
          <Notice title="Такого заказа нет" action={<ButtonLink to="/app/plans">К тарифам</ButtonLink>}>
            Возможно, он создан в другом аккаунте. Проверьте, под какой почтой или Telegram вы вошли.
          </Notice>
        ) : (
          <LoadError error={error} retry={first} />
        )
      ) : !order ? (
        <Skeleton rows={3} />
      ) : (
        <State order={order} leaving={leaving} retry={retry} until={access.until} seen={Boolean(access.seen)} />
      )}
      {again.error && <Notice tone="error">{again.error.message}</Notice>}
    </main>
  );
}

function State({
  order,
  leaving,
  retry,
  until,
  seen,
}: {
  order: Checkout;
  leaving: boolean;
  retry: React.ReactNode;
  until: string | undefined;
  seen: boolean;
}) {
  switch (order.state) {
    case "preparing":
      return (
        <Notice tone="wait" title="Готовим счёт">
          {order.slow
            ? "Это занимает дольше обычного. Не закрывайте страницу: счёт появится здесь. Если передумали, просто вернитесь к тарифам."
            : "Сейчас откроется страница оплаты."}
        </Notice>
      );
    case "awaiting":
      return leaving ? (
        <Notice tone="wait" title="Открываем страницу оплаты">
          Если она не открылась, подождите пару секунд и обновите страницу.
        </Notice>
      ) : (
        <>
          <Notice tone="wait" title="Ждём подтверждения">
            Если вы уже оплатили, ничего делать не нужно: как только платёж подтвердится, доступ включится сам. Не
            оплатили&nbsp;— вернитесь к оплате
            {order.expires_at ? `, счёт действует до ${deadline(order.expires_at)}` : ""}.
          </Notice>
          {order.pay_url && (
            <ButtonOut href={order.pay_url} icon="external">
              Вернуться к оплате
            </ButtonOut>
          )}
        </>
      );
    case "paid":
      return order.applied ? (
        <Notice
          tone="good"
          title={until ? `Готово: доступ до ${date(until)}` : "Готово: доступ включён"}
          action={
            seen ? (
              <ButtonLink to="/app">В кабинет</ButtonLink>
            ) : (
              <ButtonLink to="/app/connect" icon="plug">
                Подключиться
              </ButtonLink>
            )
          }
        >
          {order.bonus_days
            ? `Оплата прошла. К вашему сроку прибавлены оплаченные дни и ещё ${days(order.bonus_days)} в\u00a0подарок.`
            : "Оплата прошла, дни прибавлены к вашему сроку."}
        </Notice>
      ) : (
        <Notice tone="wait" title="Оплата получена">
          Включаем доступ&nbsp;— это займёт несколько секунд.
        </Notice>
      );
    case "canceled":
      return (
        <Notice tone="error" title="Платёж отменён" action={retry}>
          Оплата не прошла. Можно выставить новый счёт.
        </Notice>
      );
    case "expired":
      return (
        <Notice tone="error" title="Срок счёта истёк" action={retry}>
          Если вы успели оплатить, доступ включится сам, как только платёж подтвердится. Если нет&nbsp;— выставьте новый
          счёт.
        </Notice>
      );
    case "failed":
      return (
        <Notice tone="error" title="Счёт не создан" action={retry}>
          Platega не ответила или отклонила запрос. Деньги не списаны, попробуйте ещё раз.
        </Notice>
      );
    case "unavailable":
      return (
        <Notice
          tone="error"
          title="Оплата сейчас недоступна"
          action={<ButtonLink to="/app/plans">Вернуться к тарифам</ButtonLink>}
        >
          Platega временно не принимает платежи. Попробуйте позже.
        </Notice>
      );
    case "refunded":
      return (
        <Notice
          title="Платёж возвращён"
          action={
            <ButtonLink to="/help" tone="plain">
              Написать в поддержку
            </ButtonLink>
          }
        >
          Деньги по этому заказу вернулись полностью или частично.
        </Notice>
      );
    default:
      return (
        <Notice
          tone="wait"
          title="Платёж проверяет поддержка"
          action={
            <ButtonLink to="/help" tone="plain">
              Написать в поддержку
            </ButtonLink>
          }
        >
          Данные платежа не совпали с заказом. Мы разберёмся и включим доступ или вернём деньги.
        </Notice>
      );
  }
}
