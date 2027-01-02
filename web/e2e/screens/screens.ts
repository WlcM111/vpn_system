/**
 * Все экраны сайта и их значимые состояния. Список общий для снимков,
 * геометрии, доступности и нажатий: новый экран достаточно добавить сюда.
 */
import { readdirSync, readFileSync } from "node:fs";
import type { Page, Route } from "@playwright/test";
import type { Me, PlatformId } from "../../src/lib/types.ts";
import {
  access,
  accounts,
  devices,
  directChallenge,
  emailChallenge,
  friends,
  history,
  link,
  NOW,
  orders,
  sessions,
  signedIn,
  telegramChallenge,
} from "./fixtures.ts";

interface Reply {
  status?: number;
  body: unknown;
}
/** «МЕТОД путь» → ответ. "never" — ответ не приходит: видно ожидание. */
type Api = Record<string, Reply | "never" | ((body: Record<string, unknown>, call: number) => Reply | "never")>;

export type Device = "phone" | "tablet" | "desktop";

export interface Screen {
  id: string;
  /** Экран и состояние — для указателя снимков. */
  screen: string;
  state: string;
  path: string;
  me?: Me;
  api?: Api;
  /** Действия, которые приводят к состоянию. */
  act?: (page: Page) => Promise<void>;
  /** Где состояние существует; без списка — везде. */
  devices?: Device[];
  /** Приложения на устройстве нет: ссылка на него ничего не открывает. */
  appMissing?: boolean;
}

const ok = (body: unknown): Reply => ({ body });
const fail = (status: number, code: string, message: string, details?: object): Reply => ({
  status,
  body: { error: { code, message, ...(details ? { details } : {}) } },
});

export const problems = {
  busy: fail(503, "unavailable", "Сервис временно недоступен. Попробуйте ещё раз через минуту."),
  tooMany: fail(429, "too_many", "Слишком много запросов подряд. Подождите немного и попробуйте снова."),
  email: fail(400, "invalid_email", "Проверьте адрес почты: он должен выглядеть как name@example.com."),
  username: fail(
    400,
    "invalid_username",
    "Имя в Telegram начинается с латинской буквы и состоит из букв, цифр и подчёркиваний. Его видно в настройках Telegram.",
  ),
  mail: fail(
    502,
    "mail_failed",
    "Не получилось отправить письмо. Попробуйте ещё раз через минуту или войдите через Telegram.",
  ),
  wrongCode: fail(400, "wrong_code", "Код не подошёл.", { attempts_left: 4 }),
  noAttempts: fail(410, "no_attempts", "Попытки закончились. Запросите новый код."),
  gone: fail(410, "challenge_gone", "Запрос устарел или начат в другом браузере. Начните заново."),
  ticket: fail(410, "ticket_expired", "Эта кнопка устарела. Откройте бота и нажмите «Подключиться» ещё раз."),
  noAccess: fail(409, "no_access", "Сейчас доступа нет. Начните пробный период или выберите тариф."),
  notFound: fail(404, "not_found", "Такой страницы или записи нет."),
  deviceState: fail(409, "device_state", "Список устройств изменился. Обновите страницу и попробуйте ещё раз."),
  trialTelegram: fail(
    403,
    "trial_needs_telegram",
    "Из вашей сети сегодня уже начали несколько пробных периодов. Привяжите Telegram, и мы включим ваш.",
  ),
  confirm: fail(403, "confirm_required", "Подтвердите, что это вы: пришлём код."),
};

/** Личная ссылка; без выбора на странице — то, что выбрано в боте. */
const personal = (body: Record<string, unknown>): Reply =>
  ok(link((body.platform ?? "ios") as PlatformId, String(body.app ?? "v2rage")));

/** Ответы по умолчанию для вошедшего. */
const cabinet: Api = {
  "POST access/link": personal,
  "POST connect/status": ok({ now: NOW.toISOString() }),
  "GET devices": ok(devices.usual),
  "POST devices/disconnect": ok(devices.freed),
  "POST devices/restore": ok(devices.usual),
  "POST devices/renewal": ok(devices.places),
  "POST devices/checkout": ok({ id: "0f6a8c1e-52b7-4b0e-8f39-6f1d2c3b4a59" }),
  "GET history": ok({ items: history }),
  "GET friends": ok(friends),
  "GET sessions": ok({ sessions }),
  "GET commands/*": ok({ done: true }),
  "POST trial": ok({ id: "0f6a8c1e-52b7-4b0e-8f39-6f1d2c3b4a50" }),
  "POST checkout": ok({ id: "0f6a8c1e-52b7-4b0e-8f39-6f1d2c3b4a59" }),
  "GET checkout/*": ok(orders.awaiting),
  "POST access/rotate": ok({ id: "0f6a8c1e-52b7-4b0e-8f39-6f1d2c3b4a51" }),
  "POST friends/redeem": ok({ id: "0f6a8c1e-52b7-4b0e-8f39-6f1d2c3b4a52" }),
  "POST settings/tips": ok({}),
  "POST sessions/revoke": ok({}),
  "POST auth/logout": ok({}),
};

const guest: Api = {
  "POST auth/email/start": ok(emailChallenge),
  "POST auth/telegram/start": ok(directChallenge),
  "POST link/email/start": ok({ ...emailChallenge, purpose: "link" }),
  "POST link/telegram/start": ok({ ...directChallenge, purpose: "link" }),
  "POST reauth/start": ok({ ...emailChallenge, purpose: "reauth" }),
  "POST auth/resend": ok(emailChallenge),
  "POST auth/cancel": ok({}),
  "POST auth/verify": problems.wrongCode,
  "GET auth/challenge/*": ok(directChallenge),
  "POST connect/open": personal,
  "POST connect/status": ok({ now: NOW.toISOString() }),
};

const email = (page: Page) => page.getByLabel("Почта", { exact: true });
const code = (page: Page) => page.getByLabel("Код из шести цифр");
const click = (page: Page, name: string | RegExp) => page.getByRole("button", { name }).first().click();

const askEmailCode = async (page: Page) => {
  await email(page).fill("anna.petrova@example.org");
  await click(page, "Получить код");
  await code(page).waitFor();
};
const askTelegramCode = async (page: Page, name = "anna_petrova") => {
  await page.getByRole("radio", { name: "Через Telegram" }).check();
  await page.getByLabel("Имя в Telegram").fill(name);
  await click(page, "Получить код в Telegram");
  await page.getByRole("link", { name: "Открыть бота" }).waitFor();
};
/** Имени нет: вместо сообщения — ссылка на бота. */
const byLink: Api = {
  "POST auth/telegram/start": ok(telegramChallenge),
  "GET auth/challenge/*": ok(telegramChallenge),
};
const openMore = (page: Page, name: string) => page.locator("summary", { hasText: name }).click();
const device = async (page: Page, name: string) => {
  const radio = page.locator(".devices").getByRole("radio", { name, exact: true });
  // На телефоне сначала видно только своё устройство.
  if (!(await radio.isVisible())) await click(page, "Другое устройство");
  await radio.check();
};
const order = "0f6a8c1e-52b7-4b0e-8f39-6f1d2c3b4a59";

const publicScreens: Screen[] = [
  { id: "home", screen: "Главная", state: "гость", path: "/" },
  {
    id: "home-member",
    screen: "Главная",
    state: "вошедший пользователь",
    path: "/",
    me: signedIn(access.active),
    api: { "GET devices": ok(devices.usual) },
  },
  {
    id: "home-place",
    screen: "Главная",
    state: "раскрыто окно «Аэропорт»",
    path: "/",
    act: async (page) => {
      await page.getByRole("button", { name: "Аэропорт" }).click();
    },
  },
  {
    id: "home-device",
    screen: "Главная",
    state: "выбрано устройство Android",
    path: "/",
    act: async (page) => {
      await page.getByRole("radio", { name: "Android" }).check();
    },
  },
  {
    id: "home-faq",
    screen: "Главная",
    state: "раскрыт вопрос",
    path: "/",
    act: async (page) => {
      await page.locator("#faq summary").first().click();
    },
  },
  {
    id: "menu",
    screen: "Главная",
    state: "открыто меню",
    path: "/",
    devices: ["phone", "tablet"],
    act: async (page) => {
      await click(page, "Меню");
    },
  },
  { id: "login", screen: "Вход", state: "почта", path: "/login" },
  { id: "login-trial", screen: "Вход", state: "за пробным периодом", path: "/login?trial" },
  {
    id: "login-email-invalid",
    screen: "Вход",
    state: "ошибка в адресе почты",
    path: "/login",
    api: { "POST auth/email/start": problems.email },
    act: async (page) => {
      await email(page).fill("anna.petrova");
      await click(page, "Получить код");
      await page.getByText("Проверьте адрес почты").waitFor();
    },
  },
  {
    id: "login-email-busy",
    screen: "Вход",
    state: "код отправляется",
    path: "/login",
    api: { "POST auth/email/start": "never" },
    act: async (page) => {
      await email(page).fill("anna.petrova@example.org");
      await click(page, "Получить код");
    },
  },
  {
    id: "login-email-failed",
    screen: "Вход",
    state: "письмо не отправлено",
    path: "/login",
    api: { "POST auth/email/start": problems.mail },
    act: async (page) => {
      await email(page).fill("anna.petrova@example.org");
      await click(page, "Получить код");
      await page.getByText("Не получилось отправить письмо").waitFor();
    },
  },
  { id: "login-code", screen: "Вход", state: "ввод кода из письма", path: "/login", act: askEmailCode },
  {
    id: "login-code-wrong",
    screen: "Вход",
    state: "неверный код",
    path: "/login",
    act: async (page) => {
      await askEmailCode(page);
      await code(page).fill("123456");
      await page.getByText("Осталось попыток: 4").waitFor();
    },
  },
  {
    id: "login-code-over",
    screen: "Вход",
    state: "попытки закончились",
    path: "/login",
    api: { "POST auth/verify": problems.noAttempts },
    act: async (page) => {
      await askEmailCode(page);
      await code(page).fill("123456");
      await page.getByText("Попытки закончились").waitFor();
    },
  },
  {
    id: "login-telegram",
    screen: "Вход",
    state: "Telegram",
    path: "/login",
    act: async (page) => {
      await page.getByRole("radio", { name: "Через Telegram" }).check();
    },
  },
  {
    id: "login-telegram-invalid",
    screen: "Вход",
    state: "ошибка в имени Telegram",
    path: "/login",
    api: { "POST auth/telegram/start": problems.username },
    act: async (page) => {
      await page.getByRole("radio", { name: "Через Telegram" }).check();
      await page.getByLabel("Имя в Telegram").fill("анна петрова");
      await click(page, "Получить код в Telegram");
      await page.getByText("Имя в Telegram начинается").waitFor();
    },
  },
  {
    id: "login-telegram-code",
    screen: "Вход",
    state: "код отправлен в Telegram",
    path: "/login",
    act: (page) => askTelegramCode(page),
  },
  {
    id: "login-telegram-wait",
    screen: "Вход",
    state: "имени нет, ждём перехода в бота",
    path: "/login",
    api: byLink,
    act: (page) => askTelegramCode(page, ""),
  },
  {
    id: "login-telegram-qr",
    screen: "Вход",
    state: "QR-код бота",
    path: "/login",
    api: byLink,
    act: async (page) => {
      await askTelegramCode(page, "");
      await openMore(page, "Telegram на другом устройстве");
    },
  },
  {
    id: "login-telegram-sent",
    screen: "Вход",
    state: "бот прислал код",
    path: "/login",
    api: { ...byLink, "GET auth/challenge/*": ok({ ...telegramChallenge, code_sent: true }) },
    act: async (page) => {
      await page.getByRole("radio", { name: "Через Telegram" }).check();
      await click(page, "Получить код в Telegram");
      await page.getByText("Бот прислал код в Telegram").waitFor();
    },
  },
  {
    id: "login-limited",
    screen: "Вход",
    state: "слишком много запросов",
    path: "/login",
    api: { "POST auth/email/start": problems.tooMany },
    act: async (page) => {
      await email(page).fill("anna.petrova@example.org");
      await click(page, "Получить код");
      await page.getByText("Слишком много запросов").waitFor();
    },
  },
  { id: "help", screen: "Помощь", state: "", path: "/help" },
  {
    id: "help-faq",
    screen: "Помощь",
    state: "раскрыты ответы",
    path: "/help",
    act: async (page) => {
      for (const s of await page.locator(".faq summary").all()) await s.click();
    },
  },
  { id: "apple-region", screen: "Смена страны App Store", state: "", path: "/help/apple-region" },
  { id: "legal-agreement", screen: "Документ", state: "Пользовательское соглашение", path: "/legal/agreement" },
  { id: "legal-offer", screen: "Документ", state: "Публичная оферта", path: "/legal/offer" },
  { id: "legal-privacy", screen: "Документ", state: "Политика конфиденциальности", path: "/legal/privacy" },
  { id: "legal-refund", screen: "Документ", state: "Политика возврата", path: "/legal/refund" },
  { id: "not-found", screen: "Страница не найдена", state: "", path: "/no-such-page" },
  { id: "ticket-none", screen: "Подключение из бота", state: "открыта без кнопки бота", path: "/connect" },
  { id: "ticket", screen: "Подключение из бота", state: "ссылка готова", path: "/connect#t=primer" },
  {
    id: "ticket-expired",
    screen: "Подключение из бота",
    state: "кнопка устарела",
    path: "/connect#t=primer",
    api: { "POST connect/open": problems.ticket },
  },
  {
    id: "ticket-no-access",
    screen: "Подключение из бота",
    state: "доступ закончился",
    path: "/connect#t=primer",
    api: { "POST connect/open": problems.noAccess },
  },
];

const onDevice = (id: string, title: string): Screen => ({
  id: `connect-${id}`,
  screen: "Подключение",
  state: `устройство ${title}`,
  path: "/app/connect",
  me: signedIn(access.trialNew),
  act: (page) => device(page, title),
});

const linkTelegram = (id: string, state: string, api: Api, act?: (page: Page) => Promise<void>): Screen => ({
  id,
  screen: "Привязка Telegram",
  state,
  path: "/app/settings",
  me: signedIn(access.active, accounts.emailOnly),
  api,
  act: async (page) => {
    await click(page, "Привязать Telegram");
    await page.getByRole("dialog").waitFor();
    await act?.(page);
  },
});
const startLink = async (page: Page) => {
  await page.getByRole("dialog").getByRole("button", { name: "Получить код в Telegram" }).click();
  await page.getByRole("dialog").getByRole("link", { name: "Открыть бота" }).waitFor();
};
const linkResult = (result: object, text: string) => async (page: Page) => {
  await startLink(page);
  await code(page).fill("123456");
  await page.getByText(text).waitFor();
  return void result;
};

const deviceScreen = (
  id: string,
  state: string,
  view: keyof typeof devices,
  api: Api = {},
  act?: (page: Page) => Promise<void>,
): Screen => ({
  id,
  screen: "Устройства",
  state,
  path: "/app/devices",
  me: signedIn(view === "trial" ? access.trialUsed : view === "none" ? access.none : access.active),
  api: { "GET devices": ok(devices[view]), ...api },
  ...(act ? { act } : {}),
});
const askRemove = async (page: Page) => {
  await click(page, /^Убрать устройство: iPhone 15 Pro/);
  await page.getByRole("dialog").waitFor();
};
const confirmRemove = (page: Page) =>
  page.getByRole("dialog").getByRole("button", { name: "Убрать устройство" }).click();

const pay = (id: keyof typeof orders, state: string): Screen => ({
  id: `pay-${id}`,
  screen: "Оплата",
  state,
  path: `/app/pay/${order}`,
  me: signedIn(id === "paid" ? { ...access.active, until: access.active.until } : access.trialUsed),
  api: { "GET checkout/*": ok(orders[id]) },
});

const cabinetScreens: Screen[] = [
  {
    id: "app-none",
    screen: "Кабинет",
    state: "новый аккаунт",
    path: "/app",
    me: signedIn(access.none, accounts.emailOnly),
  },
  {
    id: "app-trial",
    screen: "Кабинет",
    state: "пробный период, подключений не было",
    path: "/app",
    me: signedIn(access.trialNew, accounts.emailOnly),
  },
  {
    id: "app-trial-used",
    screen: "Кабинет",
    state: "пробный период, 3 дня",
    path: "/app",
    me: signedIn(access.trialUsed),
  },
  { id: "app-active", screen: "Кабинет", state: "оплачен", path: "/app", me: signedIn(access.active) },
  {
    id: "app-active-soon",
    screen: "Кабинет",
    state: "оплачен, скоро закончится",
    path: "/app",
    me: signedIn(access.activeSoon, accounts.telegramOnly),
  },
  { id: "app-grace", screen: "Кабинет", state: "льготный срок", path: "/app", me: signedIn(access.grace) },
  { id: "app-expired", screen: "Кабинет", state: "срок закончился", path: "/app", me: signedIn(access.expired) },
  {
    id: "app-trial-busy",
    screen: "Кабинет",
    state: "пробный период включается",
    path: "/app",
    me: signedIn(access.none, accounts.emailOnly),
    api: { "POST trial": "never" },
    act: async (page) => {
      await click(page, "Включить 7 дней бесплатно");
    },
  },
  {
    id: "app-trial-telegram",
    screen: "Кабинет",
    state: "для пробного периода нужен Telegram",
    path: "/app",
    me: signedIn(access.none, accounts.emailOnly),
    api: { "POST trial": problems.trialTelegram },
    act: async (page) => {
      await click(page, "Включить 7 дней бесплатно");
      await page.getByText("Нужно подтверждение через Telegram").waitFor();
    },
  },
  { id: "app-loading", screen: "Кабинет", state: "загрузка", path: "/app", api: { "GET me": "never" } },
  { id: "app-error", screen: "Кабинет", state: "сервис недоступен", path: "/app", api: { "GET me": problems.busy } },
  onDevice("ios", "iPhone или iPad"),
  onDevice("android", "Android"),
  onDevice("windows", "Windows"),
  onDevice("mac", "Mac"),
  onDevice("linux", "Linux"),
  {
    id: "connect-apps",
    screen: "Подключение",
    state: "другое приложение для iPhone",
    path: "/app/connect",
    me: signedIn(access.trialNew),
    act: async (page) => {
      await device(page, "iPhone или iPad");
      await page.locator(".apps").getByRole("radio", { name: "INCY" }).check();
    },
  },
  {
    id: "connect-stuck",
    screen: "Подключение",
    state: "приложение не открылось",
    path: "/app/connect",
    me: signedIn(access.trialNew),
    appMissing: true,
    act: async (page) => {
      await page.getByRole("link", { name: "Подключить", exact: true }).click();
      await page.getByText("Приложение не открылось").waitFor();
    },
  },
  {
    id: "connect-wait",
    screen: "Подключение",
    state: "ждём подключения",
    path: "/app/connect",
    me: signedIn(access.trialNew),
    act: async (page) => {
      await page.getByRole("link", { name: "Подключить", exact: true }).click();
      await page.getByText("Ждём подключения").waitFor();
    },
  },
  {
    id: "connect-seen",
    screen: "Подключение",
    state: "сервер увидел подключение",
    path: "/app/connect",
    me: signedIn(access.trialNew),
    api: {
      "POST connect/status": () => ok({ now: NOW.toISOString(), seen: new Date(NOW.getTime() + 60_000).toISOString() }),
    },
    act: async (page) => {
      await page.getByRole("link", { name: "Подключить", exact: true }).click();
      await page.getByText("VPN работает").waitFor();
    },
  },
  {
    id: "connect-refused",
    screen: "Подключение",
    state: "для устройства нет места",
    path: "/app/connect",
    me: signedIn(access.active),
    api: {
      "POST connect/status": () =>
        ok({
          now: NOW.toISOString(),
          device: {
            name: "Samsung Galaxy S24",
            status: "waiting",
            reason: "limit",
            at: new Date(NOW.getTime() + 60_000).toISOString(),
          },
        }),
    },
    act: async (page) => {
      await page.getByRole("link", { name: "Подключить", exact: true }).click();
      await page.getByText("Для этого устройства нет места").waitFor();
    },
  },
  {
    id: "connect-manual",
    screen: "Подключение",
    state: "вручную, ссылка и QR показаны",
    path: "/app/connect",
    me: signedIn(access.trialNew),
    act: async (page) => {
      await openMore(page, "Добавить вручную");
      await click(page, "Показать ссылку");
      await openMore(page, "Сканировать из приложения");
    },
  },
  {
    id: "connect-error",
    screen: "Подключение",
    state: "ссылка не загрузилась",
    path: "/app/connect",
    me: signedIn(access.trialNew),
    api: { "POST access/link": problems.busy },
  },
  {
    id: "connect-no-access",
    screen: "Подключение",
    state: "нет доступа",
    path: "/app/connect",
    me: signedIn(access.expired),
  },
  {
    id: "connect-rotate",
    screen: "Подключение",
    state: "диалог новой ссылки",
    path: "/app/connect",
    me: signedIn(access.active),
    act: async (page) => {
      await click(page, "Выпустить новую ссылку");
      await page.getByRole("dialog").waitFor();
    },
  },
  {
    id: "connect-rotated",
    screen: "Подключение",
    state: "новая ссылка готова",
    path: "/app/connect",
    me: signedIn(access.active),
    act: async (page) => {
      await click(page, "Выпустить новую ссылку");
      await page.getByRole("dialog").getByRole("button", { name: "Выпустить новую" }).click();
      await page.getByText("Новая ссылка готова").waitFor();
    },
  },
  {
    id: "plans",
    screen: "Тарифы",
    state: "без доступа",
    path: "/app/plans",
    me: signedIn(access.none, accounts.emailOnly),
  },
  { id: "plans-active", screen: "Тарифы", state: "продление", path: "/app/plans", me: signedIn(access.active) },
  {
    id: "plans-places",
    screen: "Тарифы",
    state: "с местами сверх тарифа",
    path: "/app/plans",
    me: signedIn(access.active),
    api: { "GET devices": ok(devices.crowded) },
  },
  deviceScreen("devices", "три из пяти", "usual"),
  deviceScreen("devices-crowded", "мест нет, есть лишнее и убранные", "crowded", {}, async (page) => {
    await openMore(page, "Убранные");
  }),
  deviceScreen("devices-trial", "пробный период", "trial"),
  deviceScreen("devices-none", "подписки нет", "none"),
  deviceScreen("devices-remove", "вопрос перед тем, как убрать", "usual", {}, askRemove),
  deviceScreen("devices-removed", "устройство убрано", "usual", {}, async (page) => {
    await askRemove(page);
    await confirmRemove(page);
    await page.getByText("Место свободно, цена не изменилась").waitFor();
  }),
  deviceScreen(
    "devices-stale",
    "список успел измениться",
    "usual",
    { "POST devices/disconnect": problems.deviceState },
    async (page) => {
      await askRemove(page);
      await confirmRemove(page);
      await page.getByText("Список устройств изменился").waitFor();
    },
  ),
  deviceScreen("devices-less", "вопрос перед тем, как уменьшить", "crowded", {}, async (page) => {
    await click(page, "Уменьшить на одно");
    await page.getByRole("dialog").waitFor();
  }),
  deviceScreen("devices-error", "не загрузились", "usual", { "GET devices": problems.busy }),
  {
    id: "plans-error",
    screen: "Тарифы",
    state: "заказ не создан",
    path: "/app/plans",
    me: signedIn(access.active),
    api: { "POST checkout": problems.busy },
    act: async (page) => {
      await click(page, "Оплатить 90 дней");
      await page.getByText("Сервис временно недоступен").waitFor();
    },
  },
  pay("preparing", "готовим счёт"),
  pay("slow", "счёт готовится дольше обычного"),
  pay("awaiting", "ждём подтверждения"),
  pay("received", "оплата получена, доступ включается"),
  pay("paid", "готово"),
  pay("canceled", "отменён"),
  pay("expired", "срок счёта истёк"),
  pay("failed", "счёт не создан"),
  pay("unavailable", "Platega недоступна"),
  pay("refunded", "возвращён"),
  pay("review", "проверяет поддержка"),
  pay("withPlaces", "тариф вместе с местами"),
  pay("place", "место для устройства, ждём подтверждения"),
  pay("placePaid", "место добавлено"),
  pay("placeRefused", "место сейчас не купить"),
  {
    id: "pay-not-found",
    screen: "Оплата",
    state: "чужой или неизвестный заказ",
    path: `/app/pay/${order}`,
    me: signedIn(access.trialUsed),
    api: { "GET checkout/*": problems.notFound },
  },
  {
    id: "history",
    screen: "История",
    state: "операции из бота и с сайта",
    path: "/app/history",
    me: signedIn(access.active),
  },
  {
    id: "history-empty",
    screen: "История",
    state: "операций нет",
    path: "/app/history",
    me: signedIn(access.none),
    api: { "GET history": ok({ items: null }) },
  },
  {
    id: "history-error",
    screen: "История",
    state: "не загрузилась",
    path: "/app/history",
    me: signedIn(access.active),
    api: { "GET history": problems.busy },
  },
  {
    id: "friends",
    screen: "Друзья",
    state: "есть бесплатные месяцы",
    path: "/app/friends",
    me: signedIn(access.active),
  },
  {
    id: "friends-none",
    screen: "Друзья",
    state: "приглашённых нет",
    path: "/app/friends",
    me: signedIn(access.active),
    api: { "GET friends": ok({ ...friends, invited: 0, available_months: 0 }) },
  },
  {
    id: "friends-redeemed",
    screen: "Друзья",
    state: "месяцы начислены",
    path: "/app/friends",
    me: signedIn(access.active),
    api: { "GET friends": (_, call) => ok(call > 1 ? { ...friends, available_months: 0 } : friends) },
    act: async (page) => {
      await click(page, /^Получить/);
      await page.getByText("Месяцы начислены").waitFor();
    },
  },
  {
    id: "settings",
    screen: "Настройки",
    state: "почта и Telegram привязаны",
    path: "/app/settings",
    me: signedIn(access.active),
  },
  {
    id: "settings-email",
    screen: "Настройки",
    state: "только почта",
    path: "/app/settings",
    me: signedIn(access.active, accounts.emailOnly),
  },
  {
    id: "settings-telegram",
    screen: "Настройки",
    state: "только Telegram",
    path: "/app/settings",
    me: signedIn(access.active, accounts.telegramOnly),
  },
  {
    id: "settings-long",
    screen: "Настройки",
    state: "самые длинные имена",
    path: "/app/settings",
    me: signedIn(access.active, accounts.long),
  },
  linkTelegram("link-telegram", "начало", {}),
  linkTelegram("link-telegram-wait", "ждём бота", {}, startLink),
  linkTelegram(
    "link-telegram-confirm",
    "сначала подтверждение",
    { "POST link/telegram/start": problems.confirm },
    async (page) => {
      await click(page, "Получить код в Telegram");
      await page.getByText("Подтвердите, что это вы").waitFor();
    },
  ),
  linkTelegram(
    "link-telegram-conflict",
    "платная подписка у обоих аккаунтов",
    { "POST auth/verify": ok({ purpose: "link", link: "conflict", conflict_id: 17, reason: "both_paid" }) },
    linkResult({}, "Платная подписка действует у обоих аккаунтов"),
  ),
  linkTelegram(
    "link-telegram-merged",
    "аккаунты объединены",
    {
      "POST auth/verify": ok({
        purpose: "link",
        link: "merged",
        merge: {
          until: access.active.until,
          added_days: 23,
          trial_dropped: true,
          displaced: ["Samsung Galaxy S24 (Android 15 · INCY 3.1)"],
          refresh: true,
        },
      }),
    },
    linkResult({}, "Аккаунты объединены"),
  ),
  linkTelegram(
    "link-telegram-occupied",
    "Telegram занят",
    { "POST auth/verify": ok({ purpose: "link", link: "occupied" }) },
    linkResult({}, "уже привязан другой"),
  ),
  {
    id: "link-email",
    screen: "Привязка почты",
    state: "ввод адреса",
    path: "/app/settings",
    me: signedIn(access.active, accounts.telegramOnly),
    act: async (page) => {
      await click(page, "Привязать почту");
      await page.getByRole("dialog").waitFor();
    },
  },
  {
    id: "link-email-code",
    screen: "Привязка почты",
    state: "ввод кода",
    path: "/app/settings",
    me: signedIn(access.active, accounts.telegramOnly),
    act: async (page) => {
      await click(page, "Привязать почту");
      await page.getByRole("dialog").getByLabel("Почта").fill("anna.petrova@example.org");
      await page.getByRole("dialog").getByRole("button", { name: "Получить код" }).click();
      await code(page).waitFor();
    },
  },
];

export const screens: readonly Screen[] = [
  ...publicScreens,
  ...cabinetScreens.map((s) => ({ ...s, api: { ...cabinet, ...s.api } })),
];

/**
 * Ссылки вида v2rage:// в браузере стенда открывать нечем, а незавершённый
 * переход останавливает Playwright. Нажатие остаётся, переход отменяется.
 *
 * installed — приложение как будто установлено: страница уходит на задний план
 * и возвращается. Иначе не происходит ничего, как и в настоящем браузере. Вызовов
 * для одной вкладки бывает несколько, действует последний.
 */
export async function ignoreAppLinks(page: Page, installed = true): Promise<void> {
  await page.addInitScript((opens) => {
    const stand = window as Window & { appOpens?: boolean };
    const ready = stand.appOpens !== undefined;
    stand.appOpens = opens;
    if (ready) return;
    const visibility = (value: string) => {
      Object.defineProperty(document, "visibilityState", { configurable: true, get: () => value });
      document.dispatchEvent(new Event("visibilitychange"));
    };
    document.addEventListener(
      "click",
      (event) => {
        const link = event.target instanceof Element ? event.target.closest("a") : null;
        if (!link || /^(https?|mailto):/.test(link.href)) return;
        event.preventDefault();
        if (!stand.appOpens) return;
        setTimeout(() => {
          visibility("hidden");
          visibility("visible");
        }, 200);
      },
      true,
    );
  }, installed);
}

/**
 * Уходит с прошлого экрана. Нажатие могло начать свой переход, и он обрывает наш.
 * Сохранённый шаг стирается последним: ответ, который ещё в пути, его не вернёт.
 */
async function leave(page: Page): Promise<void> {
  for (let left = 3; ; left--) {
    try {
      await page.evaluate(() => window.addEventListener("pagehide", () => sessionStorage.clear()));
      await page.goto("about:blank");
      return;
    } catch (e) {
      if (left === 0) throw e;
      await page.waitForTimeout(200);
    }
  }
}

/** Подставляет ответы API и открывает экран в нужном состоянии. */
export async function openScreen(page: Page, screen: Screen): Promise<void> {
  if (page.url().startsWith("http")) {
    // Повторное открытие в той же вкладке начинается заново: без сохранённого
    // шага и без ожидающих запросов прошлого экрана.
    await leave(page);
    await page.unrouteAll({ behavior: "ignoreErrors" });
  }
  await page.clock.setFixedTime(NOW);
  await ignoreAppLinks(page, !screen.appMissing);
  const api: Api = { "GET me": ok(screen.me ?? { signed_in: false }), ...guest, ...screen.api };
  const calls = new Map<string, number>();
  await page.route("**/api/**", async (route: Route) => {
    const request = route.request();
    const path = `${request.method()} ${new URL(request.url()).pathname.slice(5)}`;
    // Документы для всех одни и те же: их отдаёт сам сервис.
    if (path.startsWith("GET legal/")) return route.continue();
    const key = api[path] ? path : path.replace(/\/[^/]+$/, "/*");
    const call = (calls.get(key) ?? 0) + 1;
    calls.set(key, call);
    const handler = api[key];
    if (!handler) throw new Error(`экран ${screen.id}: нет ответа для ${path}`);
    const reply = typeof handler === "function" ? handler(request.postDataJSON() ?? {}, call) : handler;
    if (reply === "never") return;
    await route.fulfill({ status: reply.status ?? 200, json: reply.body });
  });
  // Страница провайдера не открывается: тесты экранов не ходят в сеть.
  await page.route("https://pay.example.com/**", (route) => route.abort("aborted"));
  await page.goto(screen.path);
  await page.evaluate(() => document.fonts.ready);
  // Ответ, которого ждёт экран загрузки, не придёт никогда.
  if (api["GET me"] !== "never") await page.waitForLoadState("networkidle");
  await screen.act?.(page);
}

/** Точки перестроения берутся из стилей: новая не останется без проверки. */
export const breakpoints: readonly number[] = (() => {
  const dir = new URL("../../src/styles/", import.meta.url);
  const css = readdirSync(dir)
    .filter((f) => f.endsWith(".css"))
    .map((f) => readFileSync(new URL(f, dir), "utf8"))
    .join("\n");
  const widths = [...css.matchAll(/\(width (?:<|>=) ([\d.]+)(rem|px)\)/g)].map(
    ([, n, unit]) => Number(n) * (unit === "rem" ? 16 : 1),
  );
  return [...new Set(widths)].filter((w) => w > 320).sort((a, b) => a - b);
})();

/** Обычная высота окна такой ширины; на больших экранах её хватает для крупного текста. */
export const heightFor = (w: number) => (w < 500 ? 780 : w < 1100 ? 1024 : w < 1600 ? 900 : 1200);

/** Малая высота: телефон боком, половина ноутбука, окно на ноутбуке 1366×768 и обе стороны границ высоты. */
export const low = [
  "543x320",
  "544x320",
  "568x320",
  "844x390",
  "700x479",
  "700x480",
  "1280x479",
  "1280x480",
  "1366x657",
  "1920x919",
  "1920x920",
  "2560x1079",
  "2560x1080",
].map((size) => {
  const [width = 0, height = 0] = size.split("x").map(Number);
  return { width, height };
});

/** Ждёт, пока закончатся видимые переходы и анимации. */
export async function settle(page: Page): Promise<void> {
  await page.mouse.move(0, 0);
  await page.evaluate(async () => {
    await document.fonts.ready;
    const running = document.getAnimations().filter((a) => {
      const { effect } = a;
      if (!(effect instanceof KeyframeEffect) || !(a.timeline instanceof DocumentTimeline)) return false;
      // В закрытом блоке <details> время анимаций стоит: ждать их нельзя.
      return Number.isFinite(Number(effect.getComputedTiming().endTime)) && effect.target?.checkVisibility();
    });
    await Promise.allSettled(running.map((a) => a.finished));
    // Последний кадр анимации должен успеть нарисоваться.
    await new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done)));
  });
}

/**
 * Для снимков: куда Playwright прокрутит страницу к нажатому элементу, зависит от
 * того, успела ли закончиться анимация. Поэтому место прокрутки задаётся явно.
 */
export async function steadyScroll(page: Page): Promise<void> {
  await page.evaluate(() => {
    if (window.scrollY === 0 || document.querySelector("dialog[open]")) return;
    const target = document.activeElement;
    if (target && target !== document.body) target.scrollIntoView({ block: "center", behavior: "instant" });
    else window.scrollTo({ top: 0, behavior: "instant" });
  });
}
