import { type ReactNode, useEffect, useState } from "react";
import { useConfig } from "../app/data.tsx";
import { Link } from "../app/router.tsx";
import { useSession } from "../app/session.tsx";
import { House, Moon, Porch, Roof, Skyline } from "../art/house.tsx";
import { Boots, Boxes, CodeCells, Desk, Phone, Servers, Signpost, SwitchOn } from "../art/rooms.tsx";
import { Airport, Cafe, Home, Hotel } from "../art/scenes.tsx";
import { currentPlatform } from "../lib/device.ts";
import { stash, useMedia } from "../lib/hooks.ts";
import type { PlatformId } from "../lib/types.ts";
import { Devices } from "../ui/connect-flow.tsx";
import { ButtonLink, ButtonOut } from "../ui/controls.tsx";
import { PromoBanner } from "../ui/promo.tsx";
import { SupportLinks } from "../ui/support.tsx";
import { Faq } from "./help.tsx";
import { PlanRow } from "./plans.tsx";

/** / — что это, зачем, как начать и сколько стоит. */
export function Landing() {
  // Приглашение друга: код нужен только при создании аккаунта.
  useEffect(() => {
    const ref = new URLSearchParams(window.location.search).get("ref");
    if (ref && /^[a-z0-9]{8}$/.test(ref)) stash.set("ref", ref);
  }, []);
  return (
    <main className="landing">
      <Hero />
      <Places />
      <Steps />
      <Prices />
      <Facts />
      <section className="floor floor-faq" id="faq" aria-labelledby="faq-title">
        <h2 id="faq-title">Вопросы</h2>
        <Faq />
      </section>
      <Finale />
    </main>
  );
}

/** Главное действие: новому — пробный период, вошедшему — кабинет. */
function Start({ children = "Попробовать 7 дней бесплатно" }: { children?: ReactNode }) {
  const { me } = useSession();
  return me?.signed_in ? (
    <ButtonLink to="/app">Открыть кабинет</ButtonLink>
  ) : (
    <ButtonLink to="/login?trial">{children}</ButtonLink>
  );
}

/** К тарифам: вошедшего — сразу к оплате, гостя — к ценам на этой странице. */
function PlansLink({ children }: { children: ReactNode }) {
  const { me } = useSession();
  return (
    <ButtonLink to={me?.signed_in ? "/app/plans" : "/#prices"} tone="plain">
      {children}
    </ButtonLink>
  );
}

function Hero() {
  return (
    <section className="hero">
      <Skyline />
      <div className="hero-inner">
        <div className="hero-text">
          <div className="hero-title">
            <h1>
              <span>Интернет</span> <span>под защитой</span>
            </h1>
            <Moon />
          </div>
          <p>
            House VPN шифрует и&nbsp;защищает ваш трафик, помогает сохранять анонимность и&nbsp;безопасность
            в&nbsp;сети. Безлимитный трафик и&nbsp;высокая скорость.
          </p>
          <Start />
          <p className="hero-note">Карта не нужна. Автосписаний нет.</p>
          <PromoBanner>
            <PlansLink>Выбрать тариф</PlansLink>
          </PromoBanner>
        </div>
        <House lit={7} className="hero-house" />
      </div>
    </section>
  );
}

const places: { title: string; text: string; scene: ReactNode }[] = [
  {
    title: "Кафе",
    text: "В открытой сети трафик соседей видно тому, кто умеет смотреть. С VPN до него дойдёт только шифр.",
    scene: <Cafe />,
  },
  {
    title: "Гостиница",
    text: "Один пароль на весь этаж. Включите VPN, прежде чем заходить в почту или в банк.",
    scene: <Hotel />,
  },
  {
    title: "Аэропорт",
    text: "Сетей много, и не все они настоящие. Соединение с нашим сервером не зависит от того, чья это точка.",
    scene: <Airport />,
  },
  {
    title: "Дома",
    text: "Своя сеть знакома, а путь до сайта\u00a0— нет. VPN закрывает соединение на участке до нашего сервера.",
    scene: <Home />,
  },
];

/**
 * Окна стоят в ряд, и раскрыто одно: последнее нажатое. На узком экране они
 * друг под другом и раскрываются независимо, чтобы нажатое окно не уезжало.
 */
function Places() {
  const [opened, setOpened] = useState([0]);
  const row = useMedia("(width >= 44rem)");
  const open = row ? opened.slice(-1) : opened;
  const toggle = (i: number) =>
    setOpened((now) => (row || !now.includes(i) ? [...now.filter((x) => x !== i), i] : now.filter((x) => x !== i)));
  return (
    <section className="floor floor-places" id="why" aria-labelledby="why-title">
      <h2 id="why-title">Где пригодится</h2>
      <ul className="places">
        {places.map((p, i) => (
          <li key={p.title} data-open={open.includes(i) || undefined}>
            {p.scene}
            <button
              type="button"
              aria-expanded={open.includes(i)}
              // В ряду одно окно раскрыто всегда: нажатие на него ничего не закроет.
              aria-disabled={(row && open.includes(i)) || undefined}
              aria-controls={`place-${i}`}
              onClick={() => toggle(i)}
            >
              {p.title}
            </button>
            <p id={`place-${i}`} hidden={!open.includes(i)}>
              {p.text}
            </p>
          </li>
        ))}
      </ul>
    </section>
  );
}

/** Три шага. Второй — настоящий выбор устройства: видно, какое приложение понадобится. */
function Steps() {
  const { offers, apps } = useConfig();
  const [platform, setPlatform] = useState<PlatformId>("ios");
  useEffect(() => setPlatform(currentPlatform()), []);
  const offer = offers[platform]?.[0];
  const app = offer && apps[offer.app];
  return (
    <section className="floor floor-steps" id="how" aria-labelledby="how-title">
      <h2 id="how-title">Как подключиться</h2>
      <ol className="steps">
        <li>
          <h3>Войдите</h3>
          <p>По почте или через Telegram. Пароль не нужен: пришлём одноразовый код.</p>
          <CodeCells />
        </li>
        <li className="steps-device">
          <h3>Выберите устройство</h3>
          <Devices value={platform} onChange={setPlatform} />
          {offer && app && (
            <div className="steps-app" aria-live="polite">
              <p>
                Понадобится приложение <b>{app.name}</b>. {offer.note}
              </p>
              <ButtonOut href={offer.install_url ?? ""} target="_blank" tone="plain" icon="download">
                {offer.store}
              </ButtonOut>
            </div>
          )}
        </li>
        <li>
          <h3>Нажмите «Подключить»</h3>
          <p>Подписка добавится в приложение сама. Останется включить VPN.</p>
          <SwitchOn />
        </li>
      </ol>
      <Start>Войти и подключиться</Start>
    </section>
  );
}

function Prices() {
  const { plans, device_rule } = useConfig();
  const { me } = useSession();
  return (
    <section className="floor floor-prices" id="prices" aria-labelledby="prices-title">
      <h2 id="prices-title">Сколько стоит</h2>
      <p className="lead">
        Каждая оплата разовая. Карта не сохраняется, сам по себе срок не продлевается. {device_rule}
      </p>
      <ul className="plans">
        <li className="plan plan-trial">
          <h3>7&nbsp;дней</h3>
          <p className="plan-price">0&nbsp;₽</p>
          <p className="plan-month">пробный период, один раз</p>
          <div className="plan-action">
            <Start>Попробовать</Start>
          </div>
        </li>
        {plans.map((p) => (
          <PlanRow key={p.code} plan={p} level="h3">
            <ButtonLink to={me?.signed_in ? "/app/plans" : "/login?next=/app/plans"} tone="plain">
              Выбрать
            </ButtonLink>
          </PlanRow>
        ))}
      </ul>
    </section>
  );
}

/** Дом в разрезе: в каждой комнате — одно подтверждённое условие. */
function Facts() {
  const { friend_rule, support } = useConfig();
  return (
    <section className="floor floor-facts" id="facts" aria-labelledby="facts-title">
      <h2 id="facts-title">Что вы получаете</h2>
      <div className="cutaway">
        <Roof />
        <ul className="rooms">
          <li>
            <h3>Одна ссылка на всё</h3>
            <p>
              Подписка добавляется один раз. Сервер и способ подключения меняются в приложении, новая ссылка для этого
              не нужна.
            </p>
            <Servers />
          </li>
          <li>
            <h3>Сайт и бот&nbsp;— один аккаунт</h3>
            <p>Входите по почте или через Telegram: срок, ссылка и история везде одинаковы.</p>
            <Signpost />
          </li>
          <li>
            <h3>Дни складываются</h3>
            <p>Оплатите раньше, чем закончится срок,&nbsp;— оставшиеся дни прибавятся к новым. И пробные тоже.</p>
            <Boxes />
          </li>
          <li>
            <h3>Месяц за друга</h3>
            <p>{friend_rule}</p>
            <Boots />
          </li>
          <li>
            <h3>Телефон и компьютер</h3>
            <p>Есть приложения для iPhone, iPad, Android, Windows, Mac и Linux.</p>
            <Desk />
          </li>
          <li>
            <h3>Поддержка в чате</h3>
            <p>
              Застряли на настройке&nbsp;— напишите @{support.telegram}. Если подключиться не удалось из‑за нас, вернём
              оплату или продлим подписку: <Link to="/legal/agreement">условия</Link>.
            </p>
            <Phone />
          </li>
        </ul>
      </div>
    </section>
  );
}

function Finale() {
  const { support } = useConfig();
  return (
    <section className="finale">
      <Skyline />
      <Porch />
      <div className="finale-inner">
        <h2>Заходите</h2>
        <p>Семь дней хватит, чтобы проверить House VPN на своих сетях. Не подойдёт&nbsp;— ничего отменять не нужно.</p>
        <div className="row">
          <Start />
        </div>
        <p className="finale-help">Остались вопросы?</p>
        <SupportLinks support={support} />
      </div>
    </section>
  );
}
