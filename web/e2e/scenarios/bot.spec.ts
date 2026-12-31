/** Бот на тех же сервисах: меню, инструкции, оплата, подсказки. */
import {
  BILLING,
  type BotMessage,
  Device,
  expect,
  linkOf,
  payFromBot,
  rejectedMessages,
  setChatMode,
  setPayment,
  sql,
  TelegramUser,
  test,
  until,
} from "../stand.ts";

test.afterAll(async () => {
  expect(await rejectedMessages(), "сообщения, которые Telegram не доставил бы").toEqual([]);
});

const labels = (m: BotMessage) => m.buttons.map((b) => b.text);

async function started(): Promise<{ user: TelegramUser; menu: BotMessage }> {
  const user = new TelegramUser();
  const menu = await user.ask("/start", (m) => m.buttons.length > 0);
  return { user, menu };
}

async function withTrial(): Promise<TelegramUser> {
  const { user } = await started();
  await user.ask("✨ Пробный период", (m) => m.buttons.some((b) => /Подключить/.test(b.text)));
  return user;
}

test("главное меню: каждая кнопка отвечает", async () => {
  const { user, menu } = await started();
  expect(labels(menu)).toContain("📲 Подключиться");
  for (const label of labels(menu)) {
    const answer = await user.ask(label, /./);
    expect(answer.text.length, label).toBeGreaterThan(5);
    await user.ask("🏠 Главное меню", (m) => m.buttons.length > 3);
  }
  // Кнопка прежней версии осталась у людей в чате и продолжает работать.
  await user.ask("⬇️ Скачать приложение", /На каком устройстве/);
});

test("инструкции: устройство → приложение → другие приложения → смена страны и обратно", async () => {
  const user = await withTrial();
  const devices = await user.ask("📲 Подключиться", /На каком устройстве/);
  for (const name of ["iPhone", "Android", "Windows", "Mac", "Linux"]) {
    const card = await user.tap(devices, new RegExp(name), (m) => m.text.includes("→"));
    expect(card.method, "экран меняется на месте").toBe("editMessageText");
    expect(card.message_id).toBe(devices.message_id);
    expect(labels(card)).toContain("🔌 Подключить");
    expect(labels(card)).toContain("📋 Добавить вручную");
    const others = await user.tap(card, /Другие приложения/, /работают эти приложения/);
    expect(others.buttons.length).toBeGreaterThan(1);
    if (name === "iPhone") {
      const region = await user.tap(others, /Как сменить страну/, /Как сменить страну Аккаунта Apple/);
      expect(region.text).toContain("Менять страну необязательно");
      expect(region.buttons.find((b) => b.url)?.url).toContain("support.apple.com/ru-ru/118283");
      await user.tap(region, /К приложениям/, /работают эти приложения/);
    }
    await user.tap(others, /Назад/, (m) => m.text.includes("→"));
  }
  // Ручной путь: личная ссылка приходит отдельным сообщением с шагами.
  const card = await user.tap(devices, /Android/, (m) => m.text.includes("→"));
  const manual = await user.tap(card, /Добавить вручную/, /\/sub\//);
  expect(manual.text).toMatch(/http:\/\/localhost:58084\/sub\/\S+/);
});

test("ЮKassa в боте: тариф → «Способ 2» → оплата → доступ; второй способ на месте", async ({ page }) => {
  const { user } = await started();
  const plans = await user.ask("💳 Купить подписку", (m) => m.buttons.some((b) => /90/.test(b.text)));
  const plan = labels(plans).find((t) => /90/.test(t)) ?? "";
  const methods = await user.ask(plan, /Выберите способ оплаты/);
  expect(labels(methods)).toEqual(expect.arrayContaining(["Способ 1 - рекомендуемый", "Способ 2"]));

  const invoice = await user.ask("Способ 2", (m) => /pay\/yookassa/.test(JSON.stringify(m)));
  const url = /http:\/\/127\.0\.0\.1:58099\/pay\/yookassa\/[\w-]+/.exec(JSON.stringify(invoice))?.[0] ?? "";
  const id = url.split("/").pop() ?? "";
  const [order] = await sql<{ status: string; amount_value: string; channel: string; provider: string }>(
    "SELECT status, amount_value::text, channel, provider FROM payments WHERE payment_id = $1",
    id,
  );
  expect(order).toEqual({ status: "pending", amount_value: "249.00", channel: "bot", provider: "yookassa" });

  // Поддельное уведомление: у провайдера платёж не оплачен — доступа нет.
  const forged = { type: "notification", event: "payment.succeeded", object: { id, status: "succeeded", paid: true } };
  const post = () =>
    fetch(`${BILLING}/webhooks/yookassa/e2e-webhook-token`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(forged),
    });
  expect((await post()).status).toBe(200);
  await page.waitForTimeout(2_000);
  expect(
    await sql("SELECT 1 FROM user_subscriptions WHERE telegram_id = $1 AND status = 'active'", user.id),
  ).toHaveLength(0);

  // Покупатель оплачивает.
  await page.goto(url);
  await expect(page.getByRole("button", { name: "Оплатить" })).toBeVisible();
  const before = (await user.messages()).length;
  await payFromBot(url);
  await user.waitFor("подтверждение оплаты", /оплат|подписк/i, before);
  await until(
    "подписка активна",
    async () =>
      (await sql("SELECT 1 FROM user_subscriptions WHERE telegram_id = $1 AND status = 'active'", user.id))[0],
  );

  // Повторы и поздняя отмена ничего не меняют.
  await post();
  await setPayment("yookassa", id, "canceled");
  await post();
  await page.waitForTimeout(2_000);
  expect(await sql("SELECT 1 FROM subscription_grants WHERE business_key = $1", id)).toHaveLength(1);
  expect(
    await sql("SELECT 1 FROM user_subscriptions WHERE telegram_id = $1 AND status = 'active'", user.id),
  ).toHaveLength(1);
});

test("Platega в боте по-прежнему работает", async () => {
  const { user } = await started();
  const plans = await user.ask("💳 Купить подписку", (m) => m.buttons.some((b) => /30/.test(b.text)));
  await user.ask(labels(plans).find((t) => /30/.test(t)) ?? "", /Выберите способ оплаты/);
  const invoice = await user.ask("Способ 1 - рекомендуемый", (m) => /pay\/platega/.test(JSON.stringify(m)));
  expect(JSON.stringify(invoice)).toContain("/pay/platega/");
});

/** Сдвигает начало пробного периода в прошлое: «прошло N часов». */
async function hoursPassed(user: TelegramUser, hours: number): Promise<void> {
  await sql(
    `UPDATE user_nudges SET anchor_at = anchor_at - $2 * interval '1 hour', due_at = due_at - $2 * interval '1 hour',
            expires_at = expires_at - $2 * interval '1 hour', next_check_at = next_check_at - $2 * interval '1 hour'
     WHERE account_id = $1 AND status = 'scheduled'`,
    user.id,
    hours,
  );
}

test("подсказка 3-го дня приходит один раз, с рабочими кнопками и отпиской", async ({ page }) => {
  const user = await withTrial();
  await sql(
    "UPDATE user_nudges SET status = 'skipped', reason = 'test' WHERE account_id = $1 AND kind = 'no_traffic'",
    user.id,
  );
  await hoursPassed(user, 48.1);
  const tip = await user.waitFor("подсказка", /третий день/, 0, 60_000);
  expect(labels(tip)).toEqual(["📲 Подключиться", "💬 Написать в поддержку", "🔕 Не присылать подсказки"]);
  await user.tap(tip, /Подключиться/, /На каком устройстве/);
  await page.waitForTimeout(35_000); // следующий проход обработчика
  expect((await user.messages()).filter((m) => /третий день/.test(m.text))).toHaveLength(1);

  await user.tap(tip, /Не присылать/, /./);
  await hoursPassed(user, 48);
  await until(
    "подсказка 5-го дня отменена",
    async () =>
      (
        await sql(
          "SELECT 1 FROM user_nudges WHERE account_id = $1 AND kind = 'trial_day5' AND status = 'skipped'",
          user.id,
        )
      )[0],
    60_000,
  );
  expect((await user.messages()).filter((m) => /До конца пробного периода/.test(m.text))).toHaveLength(0);
});

test("помощь через час: нет показаний — ждём, трафика нет — сообщение, бот заблокирован — ничего", async () => {
  const [fresh, silent, idle, blocked, active] = [
    await withTrial(),
    await withTrial(),
    await withTrial(),
    await withTrial(),
    await withTrial(),
  ];
  const users = [idle, blocked, active];
  // Четверо добавили подписку в приложение, fresh — ещё нет.
  for (const u of [silent, ...users]) expect((await new Device().refresh(await linkOf(u.id))).keys).toHaveLength(1);
  await sql(
    `INSERT INTO vpn_node_telemetry (node_id, reported_at, xray_started_at, hysteria_accounting, listed_keys, listed_accounts)
     SELECT 'e2e-node-1', now() + interval '2 minutes', now() - interval '3 days', true, array_agg(email), array_agg(telegram_id)
     FROM vpn_device_credentials WHERE telegram_id = ANY($1)
     ON CONFLICT (node_id) DO UPDATE SET reported_at = excluded.reported_at, xray_started_at = excluded.xray_started_at,
       hysteria_accounting = true, listed_keys = excluded.listed_keys, listed_accounts = excluded.listed_accounts`,
    users.map((u) => u.id),
  );
  for (const u of users) {
    await sql(
      `INSERT INTO vpn_user_traffic_node (telegram_id, node_id, uplink, downlink, reported_at)
       VALUES ($1, 'e2e-node-1', 0, $2, now() + interval '2 minutes')
       ON CONFLICT (telegram_id, node_id) DO UPDATE SET downlink = excluded.downlink, reported_at = excluded.reported_at`,
      u.id,
      u === active ? 4096 : 0,
    );
  }
  await setChatMode(blocked.id, "blocked");
  for (const u of [fresh, silent, ...users]) await hoursPassed(u, 1.02);

  // Подписку не добавляли — подключиться человек не мог, и показания узла не нужны.
  await fresh.waitFor("помощь", /VPN пока не подключён/, 0, 60_000);
  const help = await idle.waitFor("помощь", /VPN пока не подключён/, 0, 60_000);
  expect(labels(help)).toEqual(["📲 Открыть инструкцию", "💬 Написать в поддержку", "🔕 Не присылать подсказки"]);
  const status = async (u: TelegramUser) =>
    (
      await sql<{ s: string }>(
        "SELECT status || '/' || reason AS s FROM user_nudges WHERE account_id = $1 AND kind = 'no_traffic'",
        u.id,
      )
    )[0]?.s ?? "";
  await until(
    "решение по остальным",
    async () => (await status(active)).startsWith("skipped") && (await status(blocked)).startsWith("skipped"),
    60_000,
  );
  expect(await status(silent), "без показаний узла сообщение отложено").toMatch(/^scheduled\//);
  expect((await silent.messages()).filter((m) => /пока не подключён/.test(m.text))).toHaveLength(0);
  expect((await active.messages()).filter((m) => /пока не подключён/.test(m.text))).toHaveLength(0);
});
