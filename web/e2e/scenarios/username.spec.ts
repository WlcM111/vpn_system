/**
 * Имя в Telegram меняется и переходит к другим людям. У пользователя A в базе
 * старое имя, а в Telegram новое; пользователь B занял старое имя A.
 * Открывает аккаунт только неизменный ID, который сообщил сам Telegram, а код
 * по имени бот отправляет лишь нынешнему владельцу.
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
  await a.rename(`${old}_new`);
  const [profile] = await sql<{ username: string }>("SELECT username FROM telegram_users WHERE telegram_id = $1", a.id);
  expect(profile?.username, "в базе осталось старое имя").toBe(old);
  return { a, old, expires: row.expires_at.toISOString() };
}

const day = (iso: string | undefined) => (iso ?? "").slice(0, 19);

test("сначала входит A по новому имени, потом B по старому имени A", async ({ page, context, browser }) => {
  const { a, old, expires } = await renamedWithAccess();
  // Нового имени бот ещё не знает: сообщение отправить некому, помогает ссылка.
  await loginByTelegram(page, a, { username: `@${a.username}`, byLink: true });
  const mine = await me(context);
  expect(day(mine.access?.until)).toBe(day(expires));
  expect(mine.account?.telegram?.username).toBe(a.username);

  const b = new TelegramUser({ username: old, name: "Борис" });
  const other = await browser.newContext({ ignoreHTTPSErrors: true });
  await loginByTelegram(await other.newPage(), b, { username: old, byLink: true });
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
  const before = (await a.messages()).length;
  await loginByTelegram(await other.newPage(), b, { username: old, byLink: true });
  expect((await me(other)).access?.state, "чужой доступ не открылся").toBe("none");

  // Проверяя старое имя, бот узнал новое, и A получает код сразу. Чужого кода
  // ему не приходило.
  expect((await a.messages()).slice(before).filter((m) => /Код:/.test(m.text))).toHaveLength(0);
  await loginByTelegram(page, a);
  expect(day((await me(context)).access?.until)).toBe(day(expires));
  await other.close();
});

test("имя и его нынешний владелец: код приходит сразу и только ему", async ({ page, context }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await page.goto("/login");
  await page.getByRole("radio", { name: "Через Telegram" }).check();
  await page.getByLabel("Имя в Telegram").fill(`https://t.me/${user.username?.toUpperCase()}`);
  const before = (await user.messages()).length;
  await page.getByRole("button", { name: "Получить код в Telegram" }).click();
  await expect(page.getByText("Код придёт в Telegram")).toBeVisible();
  const field = page.getByLabel("Код из шести цифр");
  await expect(field).toBeFocused();
  const first = await user.codeMessage(before);

  // Повтор — через минуту; прежний код перестаёт подходить.
  await expect(page.getByRole("button", { name: /^Отправить ещё раз через/ })).toBeDisabled();
  await sql(
    "UPDATE web_auth_challenges SET asked_at = asked_at - interval '61 seconds' WHERE username_hint ILIKE $1",
    user.username,
  );
  await page.reload();
  await page.getByRole("button", { name: "Отправить ещё раз", exact: true }).click();
  const second = await user.codeMessage(before + 1);
  if (first !== second) {
    await field.fill(first);
    await expect(page.getByText(/^Код не подошёл/)).toBeVisible();
  }
  await field.fill(second);
  await expect(page).toHaveURL(/\/app/);
  expect((await me(context)).account?.telegram?.username).toBe(user.username);
  expect((await user.messages()).slice(before)).toHaveLength(2);
});

test("незнакомое имя: тот же экран, код не подходит, помогает ссылка", async ({ page, context }) => {
  const user = new TelegramUser();
  await page.goto("/login");
  await page.getByRole("radio", { name: "Через Telegram" }).check();
  await page.getByLabel("Имя в Telegram").fill(user.username ?? "");
  await page.getByRole("button", { name: "Получить код в Telegram" }).click();
  await expect(page.getByText("Код придёт в Telegram")).toBeVisible();
  await page.getByLabel("Код из шести цифр").fill("123456");
  await expect(page.getByText("Код не подошёл. Осталось попыток: 4.")).toBeVisible();
  await expect(page.getByText("Сообщения нет?")).toBeVisible();
  const code = await user.codeFrom((await page.getByRole("link", { name: "Открыть бота" }).getAttribute("href")) ?? "");
  await page.getByLabel("Код из шести цифр").fill(code);
  await expect(page).toHaveURL(/\/app/);
  expect((await me(context)).account?.telegram?.username).toBe(user.username);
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
  await loginByTelegram(page, user, { username: "", byLink: true });
  const opened = await me(context);
  expect(opened.signed_in).toBe(true);
  expect(opened.account?.telegram?.username ?? "").toBe("");
  await page.goto("/app/settings");
  await expect(page.getByText(user.name, { exact: true })).toBeVisible();
});
