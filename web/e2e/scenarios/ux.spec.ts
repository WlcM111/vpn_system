/**
 * Длина основных путей: сколько действий делает человек и сколько времени из
 * них занимают страницы и сервисы. Прохождение автоматическое, поэтому это не
 * показатели живых людей: чтение письма и раздумья сюда не входят.
 */
import { mkdirSync, writeFileSync } from "node:fs";
import { devices, type Page } from "@playwright/test";
import { ignoreAppLinks } from "../screens/screens.ts";
import { accountByEmail, expect, letters, mailCode, newEmail, sql, TelegramUser, test, until } from "../stand.ts";

test.describe.configure({ mode: "serial" });

interface Result {
  путь: string;
  начало: string;
  успех: string;
  действия: string[];
  "секунд на стенде": number;
}
const results: Result[] = [];

class Walk {
  private readonly steps: string[] = [];
  private spent = 0;
  constructor(
    private readonly name: string,
    private readonly start: string,
    private readonly success: string,
  ) {}

  /** Действие человека и ожидание того, что после него появится. */
  async act(step: string, run: () => Promise<unknown>, then: () => Promise<unknown>): Promise<void> {
    this.steps.push(step);
    const from = performance.now();
    await run();
    await then();
    this.spent += performance.now() - from;
  }

  done(limit: number): void {
    results.push({
      путь: this.name,
      начало: this.start,
      успех: this.success,
      действия: this.steps,
      "секунд на стенде": Number((this.spent / 1000).toFixed(1)),
    });
    expect(this.steps.length, `${this.name}: ${this.steps.join(" → ")}`).toBeLessThanOrEqual(limit);
  }
}

test.afterAll(() => {
  mkdirSync("test-results", { recursive: true });
  writeFileSync("test-results/ux.json", JSON.stringify(results, null, 2));
  console.table(results.map((r) => ({ ...r, действия: r.действия.length })));
});

// Телефон целиком, вместе с названием браузера: по нему сайт выбирает устройство.
test.use({
  viewport: { width: 390, height: 844 },
  isMobile: true,
  hasTouch: true,
  userAgent: devices["iPhone 15"].userAgent,
});

const button = (page: Page, name: string | RegExp) => page.getByRole("button", { name }).first();
const link = (page: Page, name: string | RegExp) => page.getByRole("link", { name }).first();
const code = (page: Page) => page.getByLabel("Код из шести цифр");
const title = (page: Page, name: RegExp) => page.getByRole("heading", { level: 1, name });

test("почта: от главной до доступа, подключение, привязка Telegram, оплата", async ({ page }) => {
  test.setTimeout(180_000);
  await ignoreAppLinks(page);
  const email = newEmail("ux");
  await page.goto("/");

  const signup = new Walk("регистрация и пробный период", "главная страница", "в кабинете виден срок доступа");
  await signup.act(
    "«Попробовать 7 дней бесплатно»",
    () => link(page, "Попробовать 7 дней бесплатно").click(),
    () => page.getByLabel("Почта", { exact: true }).waitFor(),
  );
  await signup.act(
    "ввести почту",
    () => page.getByLabel("Почта", { exact: true }).fill(email),
    async () => undefined,
  );
  await signup.act(
    "«Получить код»",
    () => button(page, "Получить код").click(),
    async () => {
      await code(page).waitFor();
      await until("письмо", async () => (await letters(email)).length);
    },
  );
  const entered = await mailCode(email);
  await signup.act(
    "ввести код из письма",
    () => code(page).fill(entered),
    () => title(page, /^Доступ до/).waitFor(),
  );
  signup.done(4);

  const connect = new Walk("установка и подключение", "кабинет", "приложению передана личная ссылка");
  await connect.act(
    "«Подключиться»",
    () => link(page, "Подключиться").click(),
    () => link(page, /^Установить/).waitFor(),
  );
  await connect.act(
    "«Установить»",
    async () => expect(link(page, /^Установить/)).toHaveAttribute("href", /^https:/),
    () => link(page, "Подключить").waitFor(),
  );
  await connect.act(
    "«Подключить»",
    () => page.locator(".connect-go a.button").click(),
    () => page.getByText("Ждём подключения").waitFor(),
  );
  connect.done(3);

  const user = new TelegramUser();
  const bind = new Walk("привязка Telegram", "кабинет", "в настройках видно имя Telegram");
  await bind.act(
    "«Настройки»",
    () => link(page, "Настройки").click(),
    () => button(page, "Привязать Telegram").waitFor(),
  );
  await bind.act(
    "«Привязать Telegram»",
    () => button(page, "Привязать Telegram").click(),
    () => button(page, "Получить код в Telegram").waitFor(),
  );
  await bind.act(
    "«Получить код в Telegram»",
    () => button(page, "Получить код в Telegram").click(),
    () => link(page, "Открыть бота").waitFor(),
  );
  const bot = (await link(page, "Открыть бота").getAttribute("href")) ?? "";
  let fromBot = "";
  await bind.act(
    "«Открыть бота» и «Запустить»",
    async () => {
      fromBot = await user.codeFrom(bot);
    },
    () => page.getByText("Бот прислал код в Telegram").waitFor(),
  );
  await bind.act(
    "ввести код из бота",
    () => code(page).fill(fromBot),
    () => page.getByText(`@${user.username}`).waitFor(),
  );
  bind.done(5);

  const pay = new Walk("оплата", "кабинет", "после оплаты виден новый срок");
  await page.goto("/app");
  await pay.act(
    "«Тарифы»",
    () => link(page, "Тарифы").click(),
    () => button(page, "Оплатить 30 дней").waitFor(),
  );
  await pay.act(
    "«Оплатить»",
    () => button(page, "Оплатить 30 дней").click(),
    () => page.getByRole("heading", { name: "Platega, тестовая оплата" }).waitFor(),
  );
  await pay.act(
    "оплатить на странице провайдера",
    () => button(page, "Оплатить").click(),
    () => page.getByText(/^Готово: доступ до/).waitFor(),
  );
  pay.done(3);
  const id = await accountByEmail(email);
  expect(await sql("SELECT 1 FROM payments WHERE telegram_id = $1 AND status = 'succeeded'", id)).toHaveLength(1);
});

test("Telegram: вход по имени и привязка почты", async ({ page }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await page.goto("/");
  const login = new Walk("вход через Telegram", "главная страница", "открыт кабинет");
  await login.act(
    "«Войти»",
    () => link(page, "Войти").click(),
    () => page.getByRole("radio", { name: "Через Telegram" }).waitFor({ state: "attached" }),
  );
  await login.act(
    "«Через Telegram»",
    () => page.getByRole("radio", { name: "Через Telegram" }).click(),
    () => page.getByLabel("Имя в Telegram").waitFor(),
  );
  await login.act(
    "ввести имя (можно пропустить)",
    () => page.getByLabel("Имя в Telegram").fill(`@${user.username}`),
    async () => undefined,
  );
  await login.act(
    "«Получить код в Telegram»",
    () => button(page, "Получить код в Telegram").click(),
    () => link(page, "Открыть бота").waitFor(),
  );
  const bot = (await link(page, "Открыть бота").getAttribute("href")) ?? "";
  let fromBot = "";
  await login.act(
    "«Открыть бота» и «Запустить»",
    async () => {
      fromBot = await user.codeFrom(bot);
    },
    () => page.getByText("Бот прислал код в Telegram").waitFor(),
  );
  await login.act(
    "ввести код из бота",
    () => code(page).fill(fromBot),
    () => title(page, /Доступа пока нет/).waitFor(),
  );
  login.done(6);

  const email = newEmail("ux");
  const bind = new Walk("привязка почты", "кабинет", "в настройках видна почта");
  await bind.act(
    "«Настройки»",
    () => link(page, "Настройки").click(),
    () => button(page, "Привязать почту").waitFor(),
  );
  await bind.act(
    "«Привязать почту»",
    () => button(page, "Привязать почту").click(),
    () => page.getByLabel("Почта", { exact: true }).waitFor(),
  );
  await bind.act(
    "ввести почту",
    () => page.getByLabel("Почта", { exact: true }).fill(email),
    async () => undefined,
  );
  await bind.act(
    "«Получить код»",
    () => page.getByRole("dialog").getByRole("button", { name: "Получить код" }).click(),
    async () => {
      await code(page).waitFor();
      await until("письмо", async () => (await letters(email)).length);
    },
  );
  const entered = await mailCode(email);
  await bind.act(
    "ввести код из письма",
    () => code(page).fill(entered),
    () => page.locator("main").getByText(email).waitFor(),
  );
  bind.done(5);
});

test("бот: от меню до передачи ссылки приложению", async ({ page }) => {
  await ignoreAppLinks(page);
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await user.ask("✨ Пробный период", (m) => m.buttons.some((b) => /Подключить/.test(b.text)));
  const walk = new Walk("подключение из бота", "меню бота", "приложению передана личная ссылка");
  let answer = await user.ask("🏠 Главное меню", (m) => m.buttons.length > 3);
  await walk.act(
    "«📲 Подключиться»",
    async () => {
      answer = await user.ask("📲 Подключиться", /На каком устройстве/);
    },
    async () => undefined,
  );
  await walk.act(
    "выбрать устройство",
    async () => {
      answer = await user.tap(answer, /iPhone/, (m) => m.text.includes("→"));
    },
    async () => undefined,
  );
  const target = answer.buttons.find((b) => /Подключить/.test(b.text))?.url ?? "";
  await walk.act(
    "«🔌 Подключить» в боте",
    () => page.goto(target.replace(/^https:\/\/[^/]+/, "")),
    () => page.locator(".connect-go a.button").waitFor(),
  );
  await walk.act(
    "«Подключить» на странице",
    () => page.locator(".connect-go a.button").click(),
    () => page.getByText("Ждём подключения").waitFor(),
  );
  walk.done(4);
});
