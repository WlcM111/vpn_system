import { type ReactNode, useEffect, useState } from "react";
import { useConfig } from "../app/data.tsx";
import { useSession } from "../app/session.tsx";
import { Garland, Gift } from "../art/gift.tsx";
import type { Plan, Promo } from "../lib/types.ts";

/**
 * Акция, которую можно предложить; null — её нет, она закончилась, пока страница
 * открыта, или свой бонус человек уже получил.
 */
export function usePromo(): Promo | null {
  const { promo } = useConfig();
  const { me } = useSession();
  const [over, setOver] = useState(false);
  useEffect(() => {
    if (!promo) return;
    const check = () => setOver(Date.parse(promo.ends_at) <= Date.now());
    check();
    const timer = window.setInterval(check, 30_000);
    return () => window.clearInterval(timer);
  }, [promo]);
  return promo && !over && !(me?.signed_in && me.bonus_spent) ? promo : null;
}

/** Баннер акции; children — кнопка, если тарифы не на этом же экране. */
export function PromoBanner({ children }: { children?: ReactNode }) {
  const promo = usePromo();
  if (!promo) return null;
  return (
    <aside className="promo" aria-label={promo.title}>
      <Garland />
      <Gift />
      <div className="promo-text">
        <p className="promo-offer">
          {promo.title}: {promo.offer}
        </p>
        <p>
          <span className="promo-until">{promo.until}</span>. {promo.note}
        </p>
      </div>
      {children && <div className="promo-action">{children}</div>}
    </aside>
  );
}

/** Что акция добавит к тарифу. */
export function PlanBonus({ plan }: { plan: Plan }) {
  const promo = usePromo();
  const bonus = promo?.days[plan.code];
  if (!bonus) return null;
  // Бонус — 30, 90, 180 или 360: «дней» подходит к любому.
  return <p className="plan-bonus">+{bonus}&nbsp;дней в&nbsp;подарок</p>;
}
