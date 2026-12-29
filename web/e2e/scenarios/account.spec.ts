/** Один аккаунт для почты и Telegram: полный путь в обе стороны и защита входа. */
import {
  accountByEmail,
  expect,
  letters,
  loginByEmail,
  loginByTelegram,
  mailCode,
  me,
  newAddress,
  newEmail,
  setMailMode,
  sql,
  TelegramUser,
  test,
  until,
} from "../stand.ts";

test("регистрация по почте → пробный период → привязка Telegram → тот же доступ в боте", async ({ page, context }) => {
  const email = newEmail("anna");
  await page.goto("/");
  await page.getByRole("link", { name: "Попробовать 7 дней бесплатно" }).first().click();
  await expect(page).toHaveURL(/\/login\?trial/);
  await page.getByLabel("Почта").fill(email);
  await page.getByRole("button", { name: "Получить код" }).click();
  await page.getByLabel("Код из шести цифр").fill(await mailCode(email));

  // Пробный период включается сам: человек просил его до входа.
  await expect(page.getByRole("heading", { name: /^Доступ до/ })).toBeVisible();
  await expect(page.getByText("Осталось 7 дней")).toBeVisible();
  await expect(page.getByText("Подключений ещё не было")).toBeVisible();
  const before = await me(context);
  expect(before.access).toMatchObject({ state: "trial", days_left: 7, trial_available: false });

  // Привязка Telegram. Этот человек боту ещё не писал, и отправить ему код
  // первым бот не может: его присылает ссылка.
  const user = new TelegramUser();
  await page.getByRole("button", { name: "Привязать Telegram" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Имя в Telegram").fill(`@${user.username}`);
  await dialog.getByRole("button", { name: "Получить код в Telegram" }).click();
  const link = await dialog.getByRole("link", { name: "Открыть бота" }).getAttribute("href");
  const code = await user.codeFrom(link ?? "");
  await dialog.getByLabel("Код из шести цифр").fill(code);
  await expect(dialog).toBeHidden();
  await expect(page.getByRole("heading", { name: "Telegram не привязан" })).toBeHidden();

  // Бот показывает тот же срок и не предлагает второй пробный период.
  await user.ask("/start", (m) => m.buttons.length > 0);
  const status = await user.ask("📦 Моя подписка", /пробн/i);
  const until = new Date(before.access?.until ?? "");
  const day = until.toLocaleDateString("ru-RU", {
    timeZone: "Europe/Moscow",
    day: "2-digit",
    month: "2-digit",
    year: "numeric",
  });
  expect(status.text).toContain(day);
  const id = await accountByEmail(email);
  const [row] = await sql<{ telegram_id: string }>("SELECT telegram_id FROM accounts WHERE account_id = $1", id);
  expect(row?.telegram_id).toBe(String(user.id));
  expect(await sql("SELECT 1 FROM accounts WHERE account_id = $1", user.id), "второй аккаунт не создан").toHaveLength(
    0,
  );
});

test("привязка Telegram, который боту знаком: код приходит сразу", async ({ page, context }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await loginByEmail(page, newEmail("oleg"));
  await page.goto("/app/settings");
  await page.getByRole("button", { name: "Привязать Telegram" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Имя в Telegram").fill(user.username ?? "");
  const before = (await user.messages()).length;
  await dialog.getByRole("button", { name: "Получить код в Telegram" }).click();
  const message = await user.waitFor("код привязки", /Привязка Telegram/, before);
  await dialog.getByLabel("Код из шести цифр").fill(/\d{6}/.exec(message.text)?.[0] ?? "");
  await expect(dialog).toBeHidden();
  expect((await me(context)).account?.telegram?.username).toBe(user.username);
});

test("давний вход: перед привязкой почты код подтверждения приходит в Telegram сам", async ({ page, context }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await loginByTelegram(page, user);
  await sql(
    "UPDATE web_sessions SET confirmed_at = now() - interval '1 hour' WHERE account_id = (SELECT account_id FROM accounts WHERE telegram_id = $1)",
    user.id,
  );
  const email = newEmail("late");
  await page.goto("/app/settings");
  await page.getByRole("button", { name: "Привязать почту" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Почта").fill(email);
  await dialog.getByRole("button", { name: "Получить код" }).click();
  await expect(dialog.getByRole("heading", { name: "Подтвердите, что это вы" })).toBeVisible();
  const before = (await user.messages()).length;
  await dialog.getByRole("button", { name: "Получить код в Telegram" }).click();
  const message = await user.waitFor("код подтверждения", /Подтверждение на сайте/, before);
  await dialog.getByLabel("Код из шести цифр").fill(/\d{6}/.exec(message.text)?.[0] ?? "");
  await dialog.getByLabel("Почта").fill(email);
  await dialog.getByRole("button", { name: "Получить код" }).click();
  await dialog.getByLabel("Код из шести цифр").fill(await mailCode(email));
  await expect(dialog).toBeHidden();
  expect((await me(context)).account?.email).toBe(email);
});

test("пользователь бота входит на сайт, привязывает почту и возвращается по ней", async ({ page, context }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await user.ask("✨ Пробный период", /./);
  await until(
    "доступ из бота",
    async () => (await sql("SELECT 1 FROM user_subscriptions WHERE telegram_id = $1 AND status = 'trial'", user.id))[0],
  );

  await loginByTelegram(page, user);
  await expect(page.getByRole("heading", { name: /^Доступ до/ })).toBeVisible();
  const before = await me(context);
  expect(before.account?.telegram?.username).toBe(user.username);

  const email = newEmail("ivan");
  await page.getByRole("link", { name: "Привязать почту" }).click();
  await page.getByRole("button", { name: "Привязать почту" }).click();
  await page.getByRole("dialog").getByLabel("Почта").fill(email);
  await page.getByRole("dialog").getByRole("button", { name: "Получить код" }).click();
  await page
    .getByRole("dialog")
    .getByLabel("Код из шести цифр")
    .fill(await mailCode(email));
  await expect(page.getByText("Почта привязана")).toBeVisible();

  await page.getByRole("button", { name: "Выйти из аккаунта" }).click();
  await expect(page).toHaveURL(/\/$/);
  expect((await me(context)).signed_in).toBe(false);

  await loginByEmail(page, email);
  await expect(page.getByRole("heading", { name: /^Доступ до/ })).toBeVisible();
  const after = await me(context);
  expect(after.access?.until).toBe(before.access?.until);
  expect(after.account).toMatchObject({ email, telegram: { username: user.username } });
});

test("неверный код, исчерпанные попытки и повторная отправка", async ({ page }) => {
  const email = newEmail();
  await page.goto("/login");
  await page.getByLabel("Почта").fill(email);
  await page.getByRole("button", { name: "Получить код" }).click();
  const code = await mailCode(email);
  const wrong = code === "111111" ? "222222" : "111111";
  const field = page.getByLabel("Код из шести цифр");
  for (let left = 4; left > 0; left--) {
    await field.fill(wrong);
    await expect(page.getByText(`Осталось попыток: ${left}`)).toBeVisible();
    await expect(field).toHaveValue("");
    await expect(field).toBeFocused();
  }
  await field.fill(wrong);
  await expect(page.getByText("Попытки закончились")).toBeVisible();

  // Верный код после исчерпания попыток уже не действует: начинаем заново.
  await page.getByRole("button", { name: "Получить новый код" }).click();
  await expect(page.getByLabel("Почта")).toHaveValue(email);
});

test("код из письма действует один раз и только в том браузере, где его запросили", async ({ page, browser }) => {
  const email = newEmail();
  await page.goto("/login");
  await page.getByLabel("Почта").fill(email);
  const [started] = await Promise.all([
    page.waitForResponse("**/api/auth/email/start"),
    page.getByRole("button", { name: "Получить код" }).click(),
  ]);
  const { id } = (await started.json()) as { id: string };
  const code = await mailCode(email);

  const other = await browser.newContext({ ignoreHTTPSErrors: true, extraHTTPHeaders: { "X-Test-IP": newAddress() } });
  const headers = { "X-House-Request": "1", Origin: new URL(page.url()).origin };
  const steal = await other.request.post("/api/auth/verify", { data: { challenge: id, code }, headers });
  expect(steal.status()).toBe(410);
  expect((await me(other)).signed_in).toBe(false);

  await page.getByLabel("Код из шести цифр").fill(code);
  await expect(page).toHaveURL(/\/app/);
  const again = await page.context().request.post("/api/auth/verify", { data: { challenge: id, code }, headers });
  expect(again.status()).toBe(410);
  await other.close();
});

test("код в письме оформлен понятно и не попадает в тему", async ({ page, context }) => {
  const email = newEmail();
  await page.goto("/login");
  await page.getByLabel("Почта").fill(email);
  await page.getByRole("button", { name: "Получить код" }).click();
  await mailCode(email);
  const [letter] = await letters(email);
  expect(letter?.subject).toBe("Код для входа в House VPN");
  expect(letter?.name).toBe("House VPN");
  expect(letter?.text).toContain("Никому не сообщайте код");
  // Отдельная вкладка: у страниц сайта своя политика стилей.
  const mail = await context.newPage();
  await mail.setContent(letter?.html ?? "");
  await expect(mail.getByText(/^\d{6}$/)).toBeVisible();
  expect(await mail.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
});

test("письмо не ушло: ошибка видна, адрес сохранён, повтор работает", async ({ page }) => {
  const email = newEmail();
  await setMailMode(email, "error");
  await page.goto("/login");
  await page.getByLabel("Почта").fill(email);
  await page.getByRole("button", { name: "Получить код" }).click();
  await expect(page.getByText("Не получилось отправить письмо")).toBeVisible();
  await expect(page.getByLabel("Почта")).toHaveValue(email);
  await setMailMode(email, "ok");
  await page.getByRole("button", { name: "Получить код" }).click();
  await page.getByLabel("Код из шести цифр").fill(await mailCode(email));
  await expect(page).toHaveURL(/\/app/);
});

test("сайт не показывает, есть ли аккаунт с такой почтой", async ({ page, context }) => {
  const known = newEmail("known");
  await loginByEmail(page, known);
  await context.clearCookies();
  const answers: unknown[] = [];
  for (const email of [known, newEmail("unknown")]) {
    const r = await context.request.post("/api/auth/email/start", {
      data: { email },
      headers: { "X-House-Request": "1", Origin: new URL(page.url()).origin },
    });
    const { id: _, ...rest } = (await r.json()) as Record<string, unknown>;
    answers.push({ status: r.status(), ...rest, email: "" });
  }
  expect(answers[0]).toEqual(answers[1]);
});

test("прямая ссылка в кабинет: вход и возврат на ту же страницу", async ({ page }) => {
  await page.goto("/app/friends");
  await expect(page.getByRole("heading", { name: "Войдите в аккаунт" })).toBeVisible();
  await page.getByRole("button", { name: "Войти" }).click();
  const email = newEmail();
  await page.getByLabel("Почта").fill(email);
  await page.getByRole("button", { name: "Получить код" }).click();
  await page.getByLabel("Код из шести цифр").fill(await mailCode(email));
  await expect(page).toHaveURL(/\/app\/friends$/);
  await page.reload();
  await expect(page.getByRole("heading", { name: "Друзья" })).toBeVisible();
});

test("вход в Telegram продолжается после перезагрузки вкладки", async ({ page }) => {
  const user = new TelegramUser();
  await page.goto("/login");
  await page.getByRole("radio", { name: "Через Telegram" }).check();
  await page.getByLabel("Имя в Telegram").fill(`@${user.username}`);
  await page.getByRole("button", { name: "Получить код в Telegram" }).click();
  const link = await page.getByRole("link", { name: "Открыть бота" }).getAttribute("href");
  await page.reload();
  await expect(page.getByText(`@${user.username}`)).toBeVisible();
  await expect(page.getByRole("link", { name: "Открыть бота" })).toHaveAttribute("href", link ?? "");
  const code = await user.codeFrom(link ?? "");
  await page.getByLabel("Код из шести цифр").fill(code);
  await expect(page).toHaveURL(/\/app/);
});

test("сеансы: чужой завершается, свой остаётся", async ({ page, browser, context }) => {
  const email = newEmail();
  await loginByEmail(page, email);
  const second = await browser.newContext({ ignoreHTTPSErrors: true, extraHTTPHeaders: { "X-Test-IP": newAddress() } });
  const other = await second.newPage();
  await loginByEmail(other, email);
  expect((await me(second)).signed_in).toBe(true);

  await page.goto("/app/settings");
  await page.getByRole("button", { name: /^Завершить сеанс/ }).click();
  await expect(page.getByRole("button", { name: /^Завершить сеанс/ })).toBeHidden();
  expect((await me(second)).signed_in).toBe(false);
  expect((await me(context)).signed_in).toBe(true);
  await other.goto("/app");
  await expect(other.getByRole("heading", { name: "Войдите в аккаунт" })).toBeVisible();
  await second.close();
});
