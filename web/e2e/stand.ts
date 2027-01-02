/** Управление сквозным стендом: стаб внешних сервисов, база, пользователи Telegram. */
import { createHash, randomBytes, randomInt } from "node:crypto";
import { type BrowserContext, test as base, expect, type Page } from "@playwright/test";
import pg from "pg";

export const STUB = "http://localhost:58099";
export const BILLING = "http://localhost:58082";
export const ORCHESTRATOR = "http://localhost:58084";
export const BOT = "house_e2e_bot";
const DSN = "postgres://vpn:vpn_e2e@127.0.0.1:55432/vpn_platform?sslmode=disable";

const pool = new pg.Pool({ connectionString: DSN, max: 4, allowExitOnIdle: true });

export async function sql<T extends Record<string, unknown>>(text: string, ...args: unknown[]): Promise<T[]> {
  return (await pool.query<T>(text, args)).rows;
}

/** Повторяет проверку, пока она не вернёт значение. */
export async function until<T>(
  what: string,
  check: () => Promise<T | null | undefined | false>,
  ms = 30_000,
): Promise<T> {
  const end = Date.now() + ms;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) throw new Error(`не дождались: ${what}`);
    await new Promise((r) => setTimeout(r, 250));
  }
}

const unique = () => randomBytes(5).toString("hex");
export const newEmail = (name = "guest") => `${name}-${unique()}@example.org`;

async function control(path: string): Promise<void> {
  const r = await fetch(`${STUB}/stub/${path}`, { method: "POST" });
  if (!r.ok) throw new Error(`стаб: ${path} → ${r.status}`);
}
export const setMailMode = (to: string, mode: "ok" | "error") =>
  control(`mail/mode?to=${encodeURIComponent(to)}&mode=${mode}`);
/** Ответы Platega этому покупателю: «drop» — транзакция создана, а ответ потерян. */
export const setPlategaMode = (email: string, mode: "ok" | "error" | "drop") =>
  control(`platega/mode?key=${encodeURIComponent(email)}&mode=${mode}`);
export const setChatMode = (chat: number, mode: "ok" | "blocked" | "drop") =>
  control(`telegram/mode?chat_id=${chat}&mode=${mode}`);
export const setPayment = (provider: "platega" | "yookassa", id: string, status: string, amount = "") =>
  control(`${provider}/status/${id}?status=${status}${amount && `&amount=${amount}`}`);

interface Letter {
  at: string;
  from: string;
  name: string;
  to: string;
  subject: string;
  html: string;
  text: string;
}

export async function letters(to: string): Promise<Letter[]> {
  return (await (await fetch(`${STUB}/stub/mail?to=${encodeURIComponent(to)}`)).json()) as Letter[];
}

/** Код из последнего письма; count — каким по счёту должно быть письмо. */
export async function mailCode(to: string, count = 1): Promise<string> {
  const letter = await until(`письмо №${count} на ${to}`, async () => (await letters(to))[count - 1]);
  const code = /Код: (\d{6})/.exec(letter.text)?.[1];
  if (!code) throw new Error("в письме нет кода");
  expect(letter.html).toContain(code);
  expect(letter.subject).not.toContain(code);
  return code;
}

export interface Button {
  text: string;
  url?: string;
  callback_data?: string;
}

export interface BotMessage {
  method: string;
  message_id: number;
  at: string;
  text: string;
  buttons: Button[];
}

/** Человек в Telegram: пишет боту, нажимает кнопки, читает ответы. */
export class TelegramUser {
  readonly id: number;
  username: string | undefined;
  name: string;

  constructor(options: { username?: string | null; name?: string } = {}) {
    // Настоящие ID меньше 2^52; эти не встречаются у других тестов.
    this.id = 6_000_000_000 + randomInt(0, 900_000_000);
    this.username = options.username === null ? undefined : (options.username ?? `user_${unique()}`);
    this.name = options.name ?? "Анна";
  }

  private get from() {
    return { id: this.id, is_bot: false, first_name: this.name, ...(this.username ? { username: this.username } : {}) };
  }

  private async update(body: object): Promise<void> {
    const r = await fetch(`${STUB}/stub/telegram/update`, { method: "POST", body: JSON.stringify(body) });
    if (!r.ok) throw new Error(`событие не принято: ${r.status}`);
  }

  send(text: string): Promise<void> {
    const command = /^\/\w+/.exec(text)?.[0];
    return this.update({
      message: {
        message_id: randomInt(1, 1_000_000),
        from: this.from,
        chat: { ...this.from, type: "private" },
        date: Math.floor(Date.now() / 1000),
        text,
        ...(command ? { entities: [{ type: "bot_command", offset: 0, length: command.length }] } : {}),
      },
    });
  }

  press(data: string, messageId: number): Promise<void> {
    return this.update({
      callback_query: {
        id: unique(),
        from: this.from,
        chat_instance: "1",
        data,
        message: {
          message_id: messageId,
          chat: { ...this.from, type: "private" },
          date: Math.floor(Date.now() / 1000),
          text: "",
        },
      },
    });
  }

  async messages(): Promise<BotMessage[]> {
    const raw = (await (await fetch(`${STUB}/stub/telegram/messages?chat_id=${this.id}`)).json()) as {
      method: string;
      message_id: number;
      at: string;
      params: Record<string, string>;
    }[];
    return raw.map((m) => {
      const markup = m.params.reply_markup ? JSON.parse(m.params.reply_markup) : {};
      return {
        method: m.method,
        message_id: m.message_id,
        at: m.at,
        text: m.params.text ?? m.params.caption ?? "",
        buttons: ((markup.inline_keyboard ?? markup.keyboard ?? []) as Button[][]).flat(),
      };
    });
  }

  /** Ждёт сообщение после отметки from (число уже полученных сообщений). */
  async waitFor(
    what: string,
    match: RegExp | ((m: BotMessage) => boolean),
    from = 0,
    ms = 30_000,
  ): Promise<BotMessage> {
    const ok = typeof match === "function" ? match : (m: BotMessage) => match.test(m.text);
    return until(`сообщение бота: ${what}`, async () => (await this.messages()).slice(from).find(ok), ms);
  }

  /** Отправляет текст и ждёт ответ. */
  async ask(text: string, match: RegExp | ((m: BotMessage) => boolean)): Promise<BotMessage> {
    const before = (await this.messages()).length;
    await this.send(text);
    return this.waitFor(`ответ на «${text}»`, match, before);
  }

  /** Нажимает кнопку сообщения и ждёт ответ. */
  async tap(message: BotMessage, button: RegExp, match: RegExp | ((m: BotMessage) => boolean)): Promise<BotMessage> {
    const target = message.buttons.find((b) => button.test(b.text));
    if (!target) throw new Error(`нет кнопки ${button}: ${message.buttons.map((b) => b.text).join(" | ")}`);
    const before = (await this.messages()).length;
    if (target.callback_data) await this.press(target.callback_data, message.message_id);
    else await this.send(target.text);
    return this.waitFor(`ответ на кнопку «${target.text}»`, match, before);
  }

  /** Меняет имя в Telegram. Бот об этом не знает, пока не спросит или пока человек ему не напишет. */
  async rename(username: string): Promise<void> {
    this.username = username;
    await control(`telegram/user?chat_id=${this.id}&username=${encodeURIComponent(username)}`);
  }

  /** Код из сообщения, которое бот прислал сам; from — сколько сообщений уже было. */
  async codeMessage(from: number): Promise<string> {
    const message = await this.waitFor("код с сайта", /Код: <code>\d{6}</, from);
    return /\d{6}/.exec(message.text)?.[0] ?? "";
  }

  /** Открывает ссылку вида https://t.me/bot?start=… и возвращает код из ответа. */
  async codeFrom(botUrl: string): Promise<string> {
    const start = new URL(botUrl).searchParams.get("start");
    const answer = await this.ask(`/start ${start}`, /\d{6}/);
    return /\d{6}/.exec(answer.text)?.[0] ?? "";
  }
}

/**
 * Оплачивает счёт из бота. Возврат с такой оплаты ведёт в Telegram, поэтому
 * нажатие отправляется запросом: проверки не должны ходить на настоящий t.me.
 */
export async function payFromBot(url: string): Promise<void> {
  const r = await fetch(url, { method: "POST", body: new URLSearchParams({ result: "paid" }), redirect: "manual" });
  if (r.status !== 303) throw new Error(`оплата не принята: ${r.status}`);
}

/** Ответ на обновление подписки: ключи и названия серверов. */
export interface Feed {
  status: number;
  body: string;
  /** Разные ключи; у заглушек с пояснением ключей нет. */
  keys: string[];
  headers: Headers;
}

/** Приложение на устройстве: обновляет подписку, называя номер устройства, как настоящее. */
export class Device {
  readonly hwid = unique() + unique();

  constructor(
    readonly model = "iPhone 15",
    readonly os = "iOS",
    readonly agent = "Happ/4.5.0/ios",
  ) {}

  /** Четыре знака, по которым человек отличает одинаковые телефоны. */
  get code(): string {
    return createHash("sha256").update(this.hwid).digest("hex").slice(0, 4).toUpperCase();
  }

  async refresh(url: string): Promise<Feed> {
    const headers = {
      "User-Agent": this.agent,
      "X-HWID": this.hwid,
      "X-Device-OS": this.os,
      "X-Device-Model": this.model,
    };
    const r = await fetch(url, { headers });
    const raw = await r.text();
    const body = /^[A-Za-z0-9+/=\s]+$/.test(raw) ? Buffer.from(raw, "base64").toString() : raw;
    const keys = [...body.matchAll(/:\/\/([0-9a-f-]{36})@/g)].map((m) => m[1] ?? "").filter((k) => !/^[0-]+$/.test(k));
    return { status: r.status, body, keys: [...new Set(keys)], headers: r.headers };
  }
}

/** Личная ссылка аккаунта — та же, что в боте и в кабинете. */
export async function linkOf(account: number | string): Promise<string> {
  const [row] = await sql<{ token: string }>("SELECT token FROM subscription_tokens WHERE telegram_id = $1", account);
  if (!row) throw new Error("у аккаунта нет личной ссылки");
  return `${ORCHESTRATOR}/sub/${row.token}`;
}

/** Сообщения, которые настоящий Telegram отклонил бы: ошибки разметки, длины, кнопок. */
export async function rejectedMessages(): Promise<{ method: string; chat_id: string; reason: string; text: string }[]> {
  return await (await fetch(`${STUB}/stub/telegram/rejected`)).json();
}

let network = randomInt(0, 60_000);

/** Адрес клиента: у каждого теста своя сеть, чтобы лимиты не складывались. */
export function newAddress(): string {
  network = (network + 1) % 60_000;
  return `100.${64 + Math.floor(network / 256 / 4)}.${network % 256}.${randomInt(1, 254)}`;
}

export const test = base.extend<{ address: string; problems: string[] }>({
  // biome-ignore lint/correctness/noEmptyPattern: так Playwright определяет зависимости
  address: async ({}, use) => use(newAddress()),
  context: async ({ context, address }, use) => {
    await context.setExtraHTTPHeaders({ "X-Test-IP": address });
    await use(context);
  },
  /** Ошибки консоли и сети; тест падает, если список не пуст. */
  problems: [
    async ({ page }, use) => {
      const problems: string[] = [];
      watch(page, problems);
      await use(problems);
      expect(problems, "ошибки в консоли браузера").toEqual([]);
    },
    { auto: true },
  ],
});
export { expect };

/** Что браузеры пишут в консоль без ошибки сайта. */
const expectedNoise = new RegExp(
  [
    // Ответы, которые сценарий вызывает намеренно.
    "the server responded with a status of (4\\d\\d|50[23])",
    // Firefox: шрифты уже в памяти от прошлой страницы той же вкладки.
    "woff2” preloaded with link preload was not used",
    // Firefox сообщает, что приложения из ссылки на устройстве нет.
    "Prevented navigation to “(v2rage|happ|incy|v2raytun)://",
    // Firefox: со страницы оплаты из проверки ушли, ничего на ней не нажав.
    "“example.com” has been classified as a bounce tracker",
    // WebKit напоминает о SharedArrayBuffer, который сайту не нужен.
    "not cross-origin isolated because the Cross-Origin-Embedder-Policy",
  ].join("|"),
);

export function watch(page: Page, problems: string[]): void {
  page.on("console", (m) => {
    if ((m.type() === "error" || m.type() === "warning") && !expectedNoise.test(m.text())) problems.push(m.text());
  });
  page.on("pageerror", (e) => problems.push(`исключение: ${e.message}`));
}

/** Входит по почте через интерфейс. */
export async function loginByEmail(page: Page, email: string, path = "/login"): Promise<void> {
  const before = (await letters(email)).length;
  await page.goto(path);
  await page.getByLabel("Почта").fill(email);
  await page.getByRole("button", { name: "Получить код" }).click();
  const code = await mailCode(email, before + 1);
  await page.getByLabel("Код из шести цифр").fill(code);
  await expect(page).toHaveURL(/\/app/);
}

/**
 * Входит через Telegram. Код приходит сам, если бот знает владельца введённого
 * имени. byLink — бот его не знает или имени нет: человек открывает ссылку.
 */
export async function loginByTelegram(
  page: Page,
  user: TelegramUser,
  { username = user.username ?? "", byLink = false } = {},
): Promise<void> {
  await page.goto("/login");
  await page.getByRole("radio", { name: "Через Telegram" }).check();
  await page.getByLabel("Имя в Telegram").fill(username);
  const before = (await user.messages()).length;
  await page.getByRole("button", { name: "Получить код в Telegram" }).click();
  const link = page.getByRole("link", { name: "Открыть бота" });
  const code = byLink ? await user.codeFrom((await link.getAttribute("href")) ?? "") : await user.codeMessage(before);
  if (!username) await expect(page.getByText("Бот прислал код в Telegram")).toBeVisible();
  await page.getByLabel("Код из шести цифр").fill(code);
  await expect(page).toHaveURL(/\/app/);
}

/** Аккаунт вошедшего: ответ /api/me. */
export async function me(context: BrowserContext) {
  const r = await context.request.get("/api/me");
  return (await r.json()) as {
    signed_in: boolean;
    account?: { email?: string; telegram?: { username?: string } };
    access?: { state: string; until?: string; days_left: number; trial_available: boolean; seen?: string };
  };
}

/**
 * Попытки открыть приложение, в том числе без нажатия. Самого приложения на
 * стенде нет, поэтому браузер переход отменяет и сообщает об этом.
 */
export function appLaunches(page: Page): string[] {
  const urls: string[] = [];
  page.on("requestfailed", (r) => {
    if (!/^(https?|data|blob):/.test(r.url())) urls.push(r.url());
  });
  page.on("console", (m) => {
    const url = /Prevented navigation to “([^”]+)”/.exec(m.text())?.[1];
    if (url) urls.push(url);
  });
  return urls;
}

export async function accountByEmail(email: string): Promise<string> {
  const rows = await sql<{ account_id: string }>("SELECT account_id FROM accounts WHERE email_key = lower($1)", email);
  if (!rows[0]) throw new Error(`нет аккаунта ${email}`);
  return rows[0].account_id;
}
