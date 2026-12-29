/**
 * Имя в Telegram меняется и переходит к другим людям. У пользователя A в базе
 * старое имя, а в Telegram новое; пользователь B занял старое имя A.
 * Открывает аккаунт только неизменный ID, который сообщил сам Telegram.
 */
import { expect, loginByTelegram, me, sql, TelegramUser, test, until } from "../stand.ts";

/** A получил доступ через бота под старым именем, потом сменил имя. */
async function renamedWithAccess(): Promise<{ a: TelegramUser; old: string; expires: string }> {
  const a = new TelegramUser({ name: "Алексей" });
  const old = a.username ?? "";
  await a.ask("/start", (m) => m.buttons.length > 0);
  await a.send("✨ Пробный период");
  const row = await until("доступ A", async () => {
    const [r] = await sql<{ expires_at: Date }>(
      "SELECT expires_at FROM user_subscriptions WHERE telegram_id = $1 AND status = 'trial'",
      a.id,
    );
    return r;
  });
  a.username = `${old}_new`;
  const [profile] = await sql<{ username: string }>("SELECT username FROM telegram_users WHERE telegram_id = $1", a.id);
  expect(profile?.username, "в базе осталось старое имя").toBe(old);
  return { a, old, expires: row.expires_at.toISOString() };
}

const day = (iso: string | undefined) => (iso ?? "").slice(0, 19);

test("сначала входит A по новому имени, потом B по старому имени A", async ({ page, context, browser }) => {
  const { a, old, expires } = await renamedWithAccess();
  await loginByTelegram(page, a, `@${a.username}`);
  const mine = await me(context);
  expect(day(mine.access?.until)).toBe(day(expires));
  expect(mine.account?.telegram?.username).toBe(a.username);

  const b = new TelegramUser({ username: old, name: "Борис" });
  const other = await browser.newContext({ ignoreHTTPSErrors: true });
  await loginByTelegram(await other.newPage(), b, old);
  const his = await me(other);
  expect(his.access).toMatchObject({ state: "none", trial_available: true });
  expect(his.account?.telegram?.username).toBe(old);
  expect(day((await me(context)).access?.until), "доступ A не изменился").toBe(day(expires));
  await other.close();
});

test("сначала B входит по старому имени A, потом A по новому", async ({ page, context, browser }) => {
  const { a, old, expires } = await renamedWithAccess();
  const b = new TelegramUser({ username: old, name: "Борис" });
  const other = await browser.newContext({ ignoreHTTPSErrors: true });
  await loginByTelegram(await other.newPage(), b, old);
  expect((await me(other)).access?.state, "чужой доступ не открылся").toBe("none");

  await loginByTelegram(page, a);
  expect(day((await me(context)).access?.until)).toBe(day(expires));
  await other.close();
});

test("на сайте введено имя A, а боту написал B: открывается аккаунт B", async ({ page, context }) => {
  const { a } = await renamedWithAccess();
  const b = new TelegramUser({ name: "Борис" });
  await page.goto("/login");
  await page.getByRole("radio", { name: "Через Telegram" }).check();
  await page.getByLabel("Имя в Telegram").fill(a.username ?? "");
  await page.getByRole("button", { name: "Получить код в Telegram" }).click();
  const link = (await page.getByRole("link", { name: "Открыть бота" }).getAttribute("href")) ?? "";
  const start = new URL(link).searchParams.get("start");
  // Имя не совпало: бот предупреждает, что код откроет аккаунт того, кто его получил.
  const answer = await b.ask(`/start ${start}`, /./);
  const code = /\d{6}/.exec(answer.text)?.[0];
  expect(code, answer.text).toBeTruthy();
  await page.getByLabel("Код из шести цифр").fill(code ?? "");
  await expect(page).toHaveURL(/\/app/);
  const opened = await me(context);
  expect(opened.account?.telegram?.username).toBe(b.username);
  expect(opened.access?.state).toBe("none");
});

test("имени в Telegram нет: вход работает с пустым полем", async ({ page, context }) => {
  const user = new TelegramUser({ username: null });
  await user.ask("/start", (m) => m.buttons.length > 0);
  await loginByTelegram(page, user, "");
  const opened = await me(context);
  expect(opened.signed_in).toBe(true);
  expect(opened.account?.telegram?.username ?? "").toBe("");
  await page.goto("/app/settings");
  await expect(page.getByText(user.name, { exact: true })).toBeVisible();
});
