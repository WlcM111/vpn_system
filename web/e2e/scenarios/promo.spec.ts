/**
 * Бонус за покупку: баннер, тарифы, оплата на сайте и в боте.
 *
 * Акция действует сразу на весь стенд и меняет сроки во всех оплатах, поэтому
 * этот файл запускается после остальных (playwright.config.ts) и убирает её за
 * собой. Её условия, выключение и гонки проверяют тесты user-subscription,
 * управление — scripts/tests/promo_test.sh.
 */
import type { Page } from "@playwright/test";
import catalog from "../../src/catalog.json" with { type: "json" };
import {
  accountByEmail,
  type BotMessage,
  expect,
  loginByEmail,
  me,
  newEmail,
  sql,
  TelegramUser,
  test,
  until,
} from "../stand.ts";

const DAY = 86_400_000;
const title = "Проверочная акция";
const offer = "30 дней в подарок к любой покупке";
/** Предлоги и числа склеены с соседним словом неразрывным пробелом. */
const plain = (s: string | null) => (s ?? "").replaceAll("\u00a0", " ");

test.describe.configure({ mode: "serial" });

test.beforeAll(async ({ playwright, baseURL }) => {
  await sql(
    `INSERT INTO purchase_bonuses (campaign, title, starts_at, ends_at, monthly_days, quarterly_days, semiannual_days, annual_days)
     VALUES ($1, $2, now(), now() + interval '2 days', 30, 30, 30, 30)`,
    `e2e-${Date.now()}`,
    title,
  );
  // Сайт перечитывает условия раз в 15 секунд.
  const request = await playwright.request.newContext({ ignoreHTTPSErrors: true, ...(baseURL ? { baseURL } : {}) });
  await until("баннер на сайте", async () => (await (await request.get("/")).text()).includes(title));
  await request.dispose();
});

test.afterAll(async () => {
  await sql("DELETE FROM purchase_bonuses WHERE title = $1", title);
});

const daysLeft = (iso: string | undefined) => Math.round((Date.parse(iso ?? "") - Date.now()) / DAY);

async function pay(page: Page, days: number): Promise<void> {
  await page.goto("/app/plans");
  await page.getByRole("button", { name: `Оплатить ${days} дней` }).click();
  await page.getByRole("button", { name: "Оплатить", exact: true }).click();
  await expect(page.getByText(/^Готово: доступ до/)).toBeVisible({ timeout: 30_000 });
}

test("баннер виден до входа и не вытесняет главное, у каждого тарифа написан бонус", async ({ page }) => {
  await page.goto("/");
  const banner = page.locator(".promo");
  await expect(banner).toBeVisible();
  expect(plain(await banner.textContent())).toContain(`${title}: ${offer}`);
  expect(plain(await banner.textContent())).toContain("один раз на аккаунт");
  for (const size of ["1366x657", "1280x720", "390x664", "360x667", "768x954"]) {
    const [width = 0, height = 0] = size.split("x").map(Number);
    await page.setViewportSize({ width, height });
    const action = page.locator(".hero .button-main").first();
    await expect(action, `«Попробовать» видно сразу: ${size}`).toBeInViewport({ ratio: 1 });
  }
  for (const width of [320, 360, 390, 768, 1024, 1366, 1920]) {
    await page.setViewportSize({ width, height: 900 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), `ширина ${width}`).toBe(0);
  }
  const rows = await page.locator(".plan-bonus").allTextContents();
  expect(rows.map(plain)).toEqual(catalog.plans.map(() => "+30 дней в подарок"));
});

test("сайт: бонус обещан до оплаты, начислен один раз и больше не предлагается", async ({ page, context }) => {
  const email = newEmail("promo");
  await loginByEmail(page, email);
  await expect(page.locator(".promo")).toBeVisible();
  await pay(page, 90);
  expect(daysLeft((await me(context)).access?.until)).toBe(120);
  await expect(page.locator(".pay-bonus")).toHaveText(/^\+30.дней в.подарок по акции$/);
  await expect(page.getByText(/прибавлены оплаченные дни и ещё 30.дней в.подарок/)).toBeVisible();

  await page.goto("/app/history");
  await expect(page.getByRole("heading", { name: "Подписка на 90 дней" })).toBeVisible();
  await expect(page.getByText("Бонус за покупку")).toBeVisible();
  const id = await accountByEmail(email);
  const bonus = () => sql("SELECT 1 FROM subscription_grants WHERE telegram_id = $1 AND source = 'promo'", id);
  expect(await bonus()).toHaveLength(1);

  // Вторая покупка — без бонуса, и страница его не обещает.
  await page.goto("/app/plans");
  await expect(page.getByRole("button", { name: "Оплатить 30 дней" })).toBeVisible();
  await expect(page.locator(".promo, .plan-bonus")).toHaveCount(0);
  await pay(page, 30);
  await expect(page.locator(".pay-bonus")).toHaveCount(0);
  expect(daysLeft((await me(context)).access?.until)).toBe(150);
  expect(await bonus()).toHaveLength(1);
});

test("бот: акция видна при выборе тарифа, дни начисляются после оплаты", async ({ page }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  const buy = () => user.ask("💳 Купить подписку", (m) => m.buttons.some((b) => /30/.test(b.text)));
  const plans = await buy();
  expect(plain(plans.text)).toContain(`🎁 ${title}: ${offer}`);
  const plan = plans.buttons.find((b) => /30/.test(b.text))?.text ?? "";
  const methods = await user.ask(plan, /Выберите способ оплаты/);
  expect(plain(methods.text)).toContain("По акции добавим ещё 30 дней");
  const link = (m: BotMessage) => /http:\/\/127\.0\.0\.1:58099\/pay\/yookassa\/[\w-]+/.exec(JSON.stringify(m))?.[0];
  const invoice = await user.ask("Способ 2", (m) => Boolean(link(m)));

  const before = (await user.messages()).length;
  await page.route("https://t.me/**", (r) => r.fulfill({ body: "ok" }));
  await page.route("https://example.invalid/**", (r) => r.fulfill({ body: "ok" }));
  await page.goto(link(invoice) ?? "");
  await page.getByRole("button", { name: "Оплатить" }).click();
  await user.waitFor("бонус в сообщении об оплате", (m) => plain(m.text).includes(`${title}: +30 дней`), before);
  const [row] = await sql<{ days: number }>(
    "SELECT round(extract(epoch FROM expires_at - now()) / 86400)::int AS days FROM user_subscriptions WHERE telegram_id = $1",
    user.id,
  );
  expect(row?.days).toBe(60);
  // Свой бонус человек получил: дальше бот его не обещает.
  expect((await buy()).text).not.toContain(title);
});
