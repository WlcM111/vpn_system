/** Объединение аккаунта из бота и аккаунта по почте. */
import type { Page } from "@playwright/test";
import {
  accountByEmail,
  Device,
  expect,
  linkOf,
  loginByEmail,
  loginByTelegram,
  mailCode,
  me,
  newEmail,
  sql,
  TelegramUser,
  test,
} from "../stand.ts";

const DAY = 86_400_000;

async function buyPlan(page: Page, days: number): Promise<void> {
  await page.goto("/app/plans");
  await page.getByRole("button", { name: `Оплатить ${days} дней` }).click();
  await expect(page.getByRole("heading", { name: "Platega, тестовая оплата" })).toBeVisible();
  await page.getByRole("button", { name: "Оплатить", exact: true }).click();
  await expect(page.getByText(/^Готово: доступ до/)).toBeVisible({ timeout: 30_000 });
}

/** Привязка Telegram из настроек сайта; возвращает окно с итогом. */
async function linkTelegram(page: Page, user: TelegramUser) {
  await page.goto("/app/settings");
  await page.getByRole("button", { name: "Привязать Telegram" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Имя в Telegram").fill(`@${user.username}`);
  const before = (await user.messages()).length;
  await dialog.getByRole("button", { name: "Получить код в Telegram" }).click();
  await dialog.getByLabel("Код из шести цифр").fill(await user.codeMessage(before));
  return dialog;
}

const left = (until?: string) => Math.round((Date.parse(until ?? "") - Date.now()) / DAY);

test("подписка в боте + пробный период на сайте: один аккаунт, дни сложены, обе ссылки и все устройства работают", async ({
  page,
  context,
  browser,
  address,
}) => {
  // В боте — оплаченные 30 дней и телефон.
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  const other = await browser.newContext({ ignoreHTTPSErrors: true, extraHTTPHeaders: { "X-Test-IP": address } });
  const botSide = await other.newPage();
  await loginByTelegram(botSide, user);
  await buyPlan(botSide, 30);
  const botLink = await linkOf(user.id);
  const phone = new Device("iPhone 15");
  expect((await phone.refresh(botLink)).keys).toHaveLength(1);

  // На сайте — почта, пробный период и компьютер.
  const email = newEmail("merge");
  await loginByEmail(page, email, "/login?trial");
  await expect(page.getByRole("heading", { name: /^Доступ до/ })).toBeVisible();
  const siteId = await accountByEmail(email);
  const siteLink = await linkOf(siteId);
  const laptop = new Device("MacBook Pro", "macOS", "Happ/4.5.0/macos");
  expect((await laptop.refresh(siteLink)).keys).toHaveLength(1);

  const dialog = await linkTelegram(page, user);
  await expect(dialog.getByText("Аккаунты объединены")).toBeVisible();
  await expect(dialog.getByText("К сроку прибавлено 7 дней.")).toBeVisible();
  await dialog.getByRole("button", { name: "Понятно" }).click();

  const now = await me(context);
  expect(now.access?.state).toBe("active");
  expect(left(now.access?.until)).toBe(37);
  expect(now.account).toMatchObject({ email, telegram: { username: user.username } });

  // Обе ссылки ведут к одной подписке, у каждого устройства — свой ключ.
  const keys = [
    ...(await phone.refresh(botLink)).keys,
    ...(await phone.refresh(siteLink)).keys,
    ...(await laptop.refresh(siteLink)).keys,
  ];
  expect(keys).toHaveLength(3);
  expect(new Set(keys).size, "телефон по обеим ссылкам — одно устройство").toBe(2);
  await page.goto("/app/devices");
  await expect(page.getByText("Подключено 2 из 5.")).toBeVisible();

  // В боте — тот же срок, второго аккаунта больше нет.
  const status = await user.ask("📦 Моя подписка", /37/);
  expect(status.text).toMatch(/Осталось/);
  const [row] = await sql<{ n: string }>(
    "SELECT count(*) AS n FROM accounts WHERE merged_into IS NULL AND (account_id = $1 OR account_id = $2)",
    user.id,
    siteId,
  );
  expect(row?.n).toBe("1");
  // Вход по почте и вход через Telegram открывают один и тот же аккаунт.
  await botSide.goto("/app");
  expect((await me(other)).access?.until).toBe(now.access?.until);
  await other.close();
});

test("платная подписка у обоих: объединения нет, ничего не изменилось", async ({ page, context, browser, address }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  const other = await browser.newContext({ ignoreHTTPSErrors: true, extraHTTPHeaders: { "X-Test-IP": address } });
  const botSide = await other.newPage();
  await loginByTelegram(botSide, user);
  await buyPlan(botSide, 30);
  const email = newEmail("both");
  await loginByEmail(page, email);
  await buyPlan(page, 90);
  const before = [await me(context), await me(other)];

  const dialog = await linkTelegram(page, user);
  await expect(dialog.getByText("Платная подписка действует у обоих аккаунтов")).toBeVisible();
  await expect(dialog.getByText(/Номер обращения: \d+/)).toBeVisible();
  await dialog.getByRole("button", { name: "Закрыть" }).last().click();

  const after = [await me(context), await me(other)];
  expect(after.map((a) => a.access?.until)).toEqual(before.map((b) => b.access?.until));
  expect(after[0]?.account?.telegram).toBeFalsy();
  expect(after[1]?.account?.email).toBeFalsy();
  expect((await new Device().refresh(await linkOf(user.id))).keys).toHaveLength(1);
  expect((await new Device().refresh(await linkOf(await accountByEmail(email)))).keys).toHaveLength(1);

  // То же с другой стороны: из кабинета Telegram-аккаунта привязать занятую почту.
  await botSide.goto("/app/settings");
  await botSide.getByRole("button", { name: "Привязать почту" }).click();
  const back = botSide.getByRole("dialog");
  await back.getByLabel("Почта").fill(email);
  await back.getByRole("button", { name: "Получить код" }).click();
  await back.getByLabel("Код из шести цифр").fill(await mailCode(email, 2));
  await expect(back.getByText("Платная подписка действует у обоих аккаунтов")).toBeVisible();
  await other.close();
});
