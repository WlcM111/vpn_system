import type { ReactNode } from "react";
import { useConfig } from "../app/data.tsx";
import { Link, useRouter } from "../app/router.tsx";
import { useSignedIn } from "../app/session.tsx";
import { api } from "../lib/api.ts";
import { days } from "../lib/format.ts";
import { useAction } from "../lib/hooks.ts";
import type { Plan } from "../lib/types.ts";
import { Button, Notice } from "../ui/controls.tsx";
import { PlanBonus, PromoBanner } from "../ui/promo.tsx";

/** Создаёт заказ и открывает страницу ожидания, которая сама ведёт к оплате. */
export function useCheckout() {
  const { navigate } = useRouter();
  return useAction(async (planCode: string) => {
    const { id } = await api<{ id: string }>("checkout", { plan_code: planCode });
    navigate(`/app/pay/${id}?go`);
  });
}

/** Строка тарифа; level — уровень заголовка на той странице, где она стоит. */
export function PlanRow({ plan, level: Title, children }: { plan: Plan; level: "h2" | "h3"; children: ReactNode }) {
  return (
    <li className="plan">
      <div className="plan-term">
        <Title>{days(plan.days)}</Title>
        <PlanBonus plan={plan} />
      </div>
      <p className="plan-price">{plan.price_rub}&nbsp;₽</p>
      <p className="plan-month">
        {plan.days > 30 ? <>выходит {plan.month_rub}&nbsp;₽ за&nbsp;30&nbsp;дней</> : "минимальный срок"}
      </p>
      <div className="plan-action">{children}</div>
    </li>
  );
}

/** /app/plans — выбор срока. Способ оплаты один, поэтому второго шага нет. */
export function Plans() {
  const { plans } = useConfig();
  const { access } = useSignedIn();
  const { act, busy, error } = useCheckout();
  const active = ["trial", "active", "grace"].includes(access.state);
  return (
    <main className="page narrow">
      <h1>{active && access.state !== "trial" ? "Продлить доступ" : "Тарифы"}</h1>
      <p className="lead">
        {active ? "Оплаченные дни прибавятся к текущему сроку." : "Доступ включится сразу после оплаты."} Платёж
        разовый: карта не сохраняется, автосписаний нет.
      </p>
      <PromoBanner />
      {error && <Notice tone="error">{error.message}</Notice>}
      <ul className="plans">
        {plans.map((p) => (
          <PlanRow key={p.code} plan={p} level="h2">
            <Button busy={busy} aria-label={`Оплатить ${days(p.days)}`} onClick={() => void act(p.code)}>
              Оплатить
            </Button>
          </PlanRow>
        ))}
      </ul>
      <p className="muted small">
        Оплата проходит на странице Platega. Оплачивая, вы принимаете <Link to="/legal/offer">оферту</Link>; условия
        возврата&nbsp;— в <Link to="/legal/refund">политике возврата</Link>.
      </p>
      <p>
        <Link to="/app/history">История операций</Link>
      </p>
    </main>
  );
}
