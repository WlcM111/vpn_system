import type { ReactNode } from "react";
import { useConfig, usePageData } from "../app/data.tsx";
import { Link, useRouter } from "../app/router.tsx";
import { useLoad } from "../lib/hooks.ts";
import type { LegalDocument } from "../lib/types.ts";
import { ButtonLink, ButtonOut, LoadError, Skeleton } from "../ui/controls.tsx";
import { Icon } from "../ui/icons.tsx";
import { SupportLinks } from "../ui/support.tsx";

function DeviceRule() {
  const { device_rule } = useConfig();
  return (
    <p>
      {device_rule} Список своих устройств виден в кабинете и в боте: любое можно убрать, и его место займёт другое.
    </p>
  );
}

/** Вопросы с подтверждёнными ответами: они же — на главной и в помощи. */
const faq: { q: string; a: ReactNode }[] = [
  {
    q: "Нужна ли карта для пробного периода?",
    a: (
      <p>
        Нет. Семь дней включаются одной кнопкой, без карты. Когда они закончатся, доступ просто выключится: списывать
        нечего.
      </p>
    ),
  },
  {
    q: "Сколько устройств можно подключить?",
    a: <DeviceRule />,
  },
  {
    q: "Можно ли пользоваться без Telegram?",
    a: (
      <p>
        Да. Войдите по почте: пробный период, подключение, оплата и продление работают на сайте. Telegram можно
        привязать позже&nbsp;— тогда бот и сайт откроют один и тот же аккаунт.
      </p>
    ),
  },
  {
    q: "Нужно ли выключать VPN для российских сайтов?",
    a: (
      <p>
        Зависит от приложения. В v2RayTun вместе с подпиской приходит список сайтов, которые открываются напрямую:
        например, банков и маркетплейсов. В остальных приложениях это решают их настройки. Если сайт не открывается,
        отключите VPN и попробуйте ещё раз.
      </p>
    ),
  },
  {
    q: "Что делать, если соединение медленное?",
    a: (
      <p>
        Выберите в приложении другой вариант из списка: в подписке их несколько, и новая ссылка не нужна. Если вариант
        один, обновите подписку в приложении.
      </p>
    ),
  },
  {
    q: "Какие данные вы храните?",
    a: (
      <p>
        Содержимое трафика и посещённые сайты мы не просматриваем. Технические события&nbsp;— объём трафика, время
        подключения, нагрузка&nbsp;— сохраняются: без них сервис не работает. О ваших устройствах храним модель,
        систему, приложение и отпечаток номера, по которому узнаём устройство, а ещё помним, по какой ссылке вы пришли.
        Подробнее об обработке данных&nbsp;— в <Link to="/legal/privacy">политике конфиденциальности</Link>.
      </p>
    ),
  },
  {
    q: "Не получилось подключиться после оплаты. Вернёте деньги?",
    a: (
      <p>
        Напишите в поддержку. Если за 48&nbsp;часов после оплаты подключиться не удалось из‑за неисправности на нашей
        стороне, вернём оплату или продлим подписку. Условия&nbsp;— в <Link to="/legal/refund">политике возврата</Link>.
      </p>
    ),
  },
];

export function Faq() {
  return (
    <div className="faq">
      {faq.map((item) => (
        <details key={item.q}>
          <summary>
            {item.q}
            <Icon name="plus" />
          </summary>
          {item.a}
        </details>
      ))}
    </div>
  );
}

/** /help — помощь: сначала то, что решается самому, затем живая поддержка. */
export function Help() {
  const { support } = useConfig();
  return (
    <main className="page narrow">
      <h1>Помощь</h1>
      <section className="block">
        <h2>Не получается подключиться</h2>
        <ol className="steps-list">
          <li>Проверьте в кабинете, что доступ действует.</li>
          <li>Обновите подписку в приложении и выберите в списке другой вариант.</li>
          <li>Если приложение пустое, добавьте подписку заново.</li>
        </ol>
        <div className="row">
          <ButtonLink to="/app/connect" icon="plug">
            Открыть подключение
          </ButtonLink>
          <ButtonLink to="/help/apple-region" tone="plain">
            Приложения нет в App Store
          </ButtonLink>
        </div>
      </section>
      <section className="block">
        <h2>Написать нам</h2>
        <p>Опишите, что случилось, на каком устройстве и в каком приложении. Пароли и данные карты не присылайте.</p>
        <SupportLinks support={support} />
      </section>
      <section className="block">
        <h2>Частые вопросы</h2>
        <Faq />
      </section>
    </main>
  );
}

/** /help/apple-region — смена страны Аккаунта Apple. */
export function AppleRegion() {
  const { region_guide: guide, offers, apps, checked_at } = useConfig();
  return (
    <main className="page narrow">
      <h1>Как сменить страну App Store</h1>
      <p className="lead">{guide.avoid}</p>
      <div className="row">
        <ButtonLink to="/app/connect">Подключить v2RAGE без смены страны</ButtonLink>
      </div>
      <section className="block">
        <h2>Сначала проверьте</h2>
        <ul className="bullets">
          {guide.before.map((x) => (
            <li key={x}>{x}</li>
          ))}
        </ul>
      </section>
      <section className="block">
        <h2>На iPhone или iPad</h2>
        <ol className="steps-list">
          {guide.steps.map((x) => (
            <li key={x}>{x}</li>
          ))}
        </ol>
        <div className="row">
          <ButtonOut href={guide.source} target="_blank" tone="plain" icon="external">
            Инструкция Apple
          </ButtonOut>
        </div>
      </section>
      <section className="block">
        <h2>После смены страны</h2>
        <ul className="bullets">
          {guide.after.map((x) => (
            <li key={x}>{x}</li>
          ))}
        </ul>
        <div className="row">
          {(offers.ios ?? [])
            .filter((o) => o.foreign_store)
            .map((o) => (
              <ButtonOut key={o.app} href={o.install_url ?? ""} target="_blank" tone="plain" icon="download">
                {apps[o.app]?.name}
              </ButtonOut>
            ))}
        </div>
        <p className="muted small">
          Эти приложения есть в App Store США и Казахстана, в российском их нет. Проверено {checked_at}.
        </p>
      </section>
    </main>
  );
}

/** /legal/<документ>. При прямом входе текст уже в странице. */
export function Legal() {
  const { path } = useRouter();
  const key = path.split("/")[2] ?? "";
  const { document } = usePageData();
  if (document?.key === key) return <LegalText document={document} />;
  return <LegalRemote id={key} />;
}

function LegalRemote({ id }: { id: string }) {
  const { legal } = useConfig();
  const { data, error, reload } = useLoad<LegalDocument>(`legal/${encodeURIComponent(id)}`);
  if (data) return <LegalText document={data} />;
  return (
    <main className="page narrow">
      <h1>{legal.find((d) => d.key === id)?.title ?? "Документ"}</h1>
      {error ? <LoadError error={error} retry={reload} /> : <Skeleton rows={8} />}
    </main>
  );
}

function LegalText({ document }: { document: LegalDocument }) {
  return (
    <main className="page narrow legal">
      <h1>{document.title}</h1>
      {/* biome-ignore lint/security/noDangerouslySetInnerHtml: разметку строит сервер из своих текстов, остальное экранировано (legalHTML) */}
      <div suppressHydrationWarning dangerouslySetInnerHTML={{ __html: document.html }} />
    </main>
  );
}

export function NotFound() {
  return (
    <main className="page narrow">
      <h1>Такой страницы нет</h1>
      <p className="lead">Проверьте адрес или начните с главной.</p>
      <div className="row">
        <ButtonLink to="/">На главную</ButtonLink>
        <ButtonLink to="/help" tone="plain">
          Помощь
        </ButtonLink>
      </div>
    </main>
  );
}
