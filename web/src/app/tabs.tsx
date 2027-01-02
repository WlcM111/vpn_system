import { useCallback, useLayoutEffect, useRef } from "react";
import { Icon, type IconName } from "../ui/icons.tsx";
import { calm, Link, useRouter } from "./router.tsx";

const tabs: { to: string; title: string; icon: IconName }[] = [
  { to: "/app", title: "Дом", icon: "home" },
  { to: "/app/connect", title: "Подключение", icon: "plug" },
  { to: "/app/plans", title: "Тарифы", icon: "tag" },
  { to: "/app/friends", title: "Друзья", icon: "friends" },
  { to: "/app/settings", title: "Настройки", icon: "settings" },
];

/** Место подсветки: отступы от краёв меню, px. */
interface Spot {
  left: number;
  right: number;
}
const cut = ({ left, right }: Spot) => `inset(var(--rail-pad) ${right}px var(--rail-pad) ${left}px round var(--turn))`;

/** Сколько едет подсветка, мс: к соседнему разделу — быстрее, через всё меню — чуть дольше. */
const rideTime = (way: number) => Math.min(420, 240 + Math.abs(way) * 0.4);

// Передний край трогается сразу, задний догоняет: в пути подсветка вытягивается,
// на месте собирается.
const lead = (t: number) => 1 - (1 - t) ** 3.5;
const follow = (t: number) => 1 - (1 - t) ** 3.5 * (1 + 2 * t);

/** Где подсветка, когда прошла долю пути t. */
function midway(from: Spot, to: Spot, t: number): Spot {
  const [left, right] = to.left > from.left ? [follow(t), lead(t)] : [lead(t), follow(t)];
  return { left: from.left + (to.left - from.left) * left, right: from.right + (to.right - from.right) * right };
}

/**
 * Разделы кабинета. Подсветка — «включённая» копия меню поверх обычной, видимая
 * только в вырезе над открытым разделом. При переходе вырез едет к новому разделу
 * через все, что между ними, и надписи белеют ровно под ним.
 */
export function Tabs() {
  const { path } = useRouter();
  const rail = useRef<HTMLElement>(null);
  const lit = useRef<HTMLDivElement>(null);
  const ride = useRef<{ from: Spot; to: Spot; motion: Animation | null } | null>(null);

  const place = useCallback((move: boolean) => {
    const here = rail.current?.querySelector("a[aria-current]");
    // Страница не из меню: подсветка гаснет на месте и отсюда же поедет дальше.
    if (!rail.current || !lit.current || !here) return;
    const [edge, box] = [rail.current.getBoundingClientRect(), here.getBoundingClientRect()];
    const to = { left: box.left - edge.left, right: edge.right - box.right };
    const last = ride.current;
    if (last && Math.abs(last.to.left - to.left) + Math.abs(last.to.right - to.right) < 0.1) return;
    // Прошлая поездка могла не закончиться: новая начинается там, где подсветка сейчас.
    const from = last ? midway(last.from, last.to, last.motion?.effect?.getComputedTiming().progress ?? 1) : to;
    last?.motion?.cancel();
    lit.current.style.clipPath = cut(to);
    let motion: Animation | null = null;
    if (last && move && !calm()) {
      // Края едут с разной скоростью, поэтому путь задан точками. Переменные в
      // стилях не подходят: WebKit бросает их на полпути, если переход прерван.
      const points = Array.from({ length: 17 }, (_, i) => ({ clipPath: cut(midway(from, to, i / 16)) }));
      motion = lit.current.animate(points, { id: "ride", duration: rideTime(to.left - from.left) });
    }
    ride.current = { from, to, motion };
  }, []);

  // biome-ignore lint/correctness/useExhaustiveDependencies: новый адрес — новое место
  useLayoutEffect(() => place(true), [path, place]);
  useLayoutEffect(() => {
    // Загрузился шрифт, изменилось окно или размер текста: место уточняется без
    // поездки. Следим за рамкой целиком: от ширины окна зависят и поля надписей.
    const watch = new ResizeObserver(() => place(false));
    for (const link of rail.current?.querySelectorAll("a") ?? []) watch.observe(link, { box: "border-box" });
    return () => watch.disconnect();
  }, [place]);

  return (
    <nav ref={rail} aria-label="Кабинет" className="tabs">
      {tabs.map((t) => (
        <Link key={t.to} to={t.to} aria-current={path === t.to ? "page" : undefined}>
          <Icon name={t.icon} />
          <span>{t.title}</span>
        </Link>
      ))}
      <div ref={lit} className="tabs-lit" data-off={tabs.every((t) => t.to !== path) || undefined} aria-hidden="true">
        {tabs.map((t) => (
          <span key={t.to} className="tab">
            <Icon name={t.icon} />
            {/* Надпись рисуют стили: поиск по странице не найдёт её дважды. */}
            <span data-text={t.title} />
          </span>
        ))}
      </div>
    </nav>
  );
}
