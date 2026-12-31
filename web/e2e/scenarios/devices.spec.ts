/** Устройства: свои ключи у каждого, предел, отключение, возврат и места за доплату — на сайте и в боте. */
import type { Page } from "@playwright/test";
import {
  accountByEmail,
  type BotMessage,
  Device,
  expect,
  linkOf,
  loginByEmail,
  loginByTelegram,
  newEmail,
  payFromBot,
  sql,
  TelegramUser,
  test,
  until,
} from "../stand.ts";

const labels = (m: BotMessage) => m.buttons.map((b) => b.text);
const iphones = (n: number) => Array.from({ length: n }, (_, i) => new Device(`iPhone ${i + 11}`));

/** Все устройства по очереди добавляют подписку; у каждого получившего доступ ключ свой. */
async function connect(url: string, devices: Device[]): Promise<string[]> {
  const keys: string[] = [];
  for (const d of devices) {
    const feed = await d.refresh(url);
    expect(feed.keys, `${d.model} получает один ключ`).toHaveLength(1);
    keys.push(feed.keys[0] ?? "");
  }
  expect(new Set(keys).size, "ключи не повторяются").toBe(devices.length);
  return keys;
}

const bill = (page: Page, amount: string) => page.getByText(new RegExp(`Сумма: ${amount}(\\.00)? RUB`));

/** Оплачивает счёт, открытый на странице Platega, и возвращается на сайт. */
async function pay(page: Page, amount: string): Promise<void> {
  await expect(page.getByRole("heading", { name: "Platega, тестовая оплата" })).toBeVisible();
  await expect(bill(page, amount)).toBeVisible();
  await page.getByRole("button", { name: "Оплатить" }).click();
}

async function buyPlan(page: Page, days: number, amount: string): Promise<void> {
  await page.goto("/app/plans");
  await page.getByRole("button", { name: `Оплатить ${days} дней` }).click();
  await pay(page, amount);
  await expect(page.getByText(/^Готово: доступ до/)).toBeVisible({ timeout: 30_000 });
}

const removeButton = (page: Page, d: Device) =>
  page.getByRole("button", { name: `Убрать устройство: ${d.model}, код ${d.code}` });

test("сайт: шестому места нет → убрать одно → место занимает другое → вернуть с новыми ключами", async ({ page }) => {
  const email = newEmail("devices");
  await loginByEmail(page, email, "/login?trial");
  await expect(page.getByRole("heading", { name: /^Доступ до/ })).toBeVisible();
  const url = await linkOf(await accountByEmail(email));
  const all = iphones(6);
  const [first, sixth] = [all[0] as Device, all[5] as Device];
  const keys = await connect(url, all.slice(0, 5));

  const refused = await sixth.refresh(url);
  expect(refused.status, "ответ с объяснением, а не ошибка").toBe(200);
  expect(refused.keys).toEqual([]);
  expect(decodeURIComponent(refused.body)).toContain("Все места для устройств заняты: 5 из 5");

  await page.goto("/app");
  await expect(page.getByText("Подключено 5 из 5. Без доступа: 1.")).toBeVisible();
  await page.getByRole("link", { name: "Управлять устройствами" }).click();
  await expect(page.getByText("Подключено 5 из 5. Свободных мест нет.")).toBeVisible();
  // Порядок — по дате добавления.
  await expect(page.locator("section", { hasText: "Подключены" }).locator(".device-name")).toHaveText(
    all.slice(0, 5).map((d) => d.model),
  );
  await expect(page.locator("section", { hasText: "Без доступа" }).getByText("Не хватило места.")).toBeVisible();

  await removeButton(page, first).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.getByText("Цена подписки не изменится.")).toBeVisible();
  await dialog.getByRole("button", { name: "Оставить" }).click();
  await expect(removeButton(page, first), "отказ ничего не меняет").toBeVisible();
  await removeButton(page, first).click();
  await dialog.getByRole("button", { name: "Убрать устройство" }).click();
  await expect(page.getByText(`${first.model}: убрано из подписки. Место свободно, цена не изменилась.`)).toBeVisible();
  expect((await first.refresh(url)).keys, "убранное само не возвращается").toEqual([]);

  // Место сразу занимает другое устройство, и вернуть первое уже некуда.
  await connect(url, [sixth]);
  await page.getByRole("button", { name: "Вернуть", exact: true }).click();
  await expect(page.getByText(/Свободных мест нет/).first()).toBeVisible();
  expect((await first.refresh(url)).keys).toEqual([]);

  await removeButton(page, sixth).click();
  await dialog.getByRole("button", { name: "Убрать устройство" }).click();
  await expect(page.getByText(`${sixth.model}: убрано из подписки.`)).toBeVisible();
  await page.locator("summary", { hasText: "Убранные: 2" }).click();
  await page.getByRole("button", { name: `Вернуть устройство: ${first.model}, код ${first.code}` }).click();
  await expect(page.getByText(`${first.model} снова в подписке.`)).toBeVisible();
  const [fresh] = await connect(url, [first]);
  expect(keys, "прежние ключи больше не действуют").not.toContain(fresh);
});

test("сайт: место за 29 ₽ → шестое устройство → тариф дороже → уменьшить → тариф прежний, место до конца срока", async ({
  page,
}) => {
  const email = newEmail("places");
  await loginByEmail(page, email);
  await buyPlan(page, 30, "89");
  const url = await linkOf(await accountByEmail(email));
  const all = iphones(7);
  await connect(url, all.slice(0, 5));

  await page.goto("/app/devices");
  await page.getByRole("button", { name: /^Добавить место, 29/ }).click();
  await pay(page, "29");
  await expect(page.getByText("Готово: место добавлено")).toBeVisible({ timeout: 30_000 });
  await connect(url, [all[5] as Device]);
  expect((await (all[6] as Device).refresh(url)).keys, "место куплено одно").toEqual([]);

  // Место входит в следующую оплату тарифа.
  const invoice = async (amount: string) => {
    await page.goto("/app/plans");
    await page.getByRole("button", { name: "Оплатить 30 дней" }).click();
    await expect(bill(page, amount)).toBeVisible();
    await page.getByRole("button", { name: "Отказаться" }).click();
    await expect(page.getByText("Платёж отменён")).toBeVisible({ timeout: 30_000 });
  };
  await page.goto("/app/plans");
  await expect(page.getByText("118").first()).toBeVisible();
  await invoice("118");

  await page.goto("/app/devices");
  await page.getByRole("button", { name: "Уменьшить на одно" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Уменьшить на одно" }).click();
  await expect(page.getByText("Готово: в следующую оплату войдёт на одно место меньше.")).toBeVisible();
  expect((await (all[5] as Device).refresh(url)).keys, "оплаченное место остаётся").toHaveLength(1);
  await invoice("89");

  await page.goto("/app/devices");
  await page.getByRole("button", { name: "Вернуть место" }).click();
  await expect(page.getByText("Место снова войдёт в следующую оплату.")).toBeVisible();
  await buyPlan(page, 30, "118");
  await page.goto("/app/devices");
  await expect(page.getByText("Подключено 6 из 6.")).toBeVisible();
  await page.goto("/app/history");
  await expect(page.getByText("Место для устройства").first()).toBeVisible();
});

test("бот: три действия раздела, список кнопок по устройствам, покупка и удаление места", async ({ page }) => {
  const user = new TelegramUser();
  const menu = await user.ask("/start", (m) => m.buttons.length > 0);
  expect(labels(menu)).toContain("📱 Управление устройствами");
  await loginByTelegram(page, user);
  await buyPlan(page, 30, "89");
  const url = await linkOf(user.id);
  const all = iphones(7);
  await connect(url, all.slice(0, 5));

  const section = await user.ask("📱 Управление устройствами", /Управление устройствами/);
  expect(labels(section)).toEqual([
    "➕ Добавить новое устройство",
    "➖ Удалить устройство из подписки",
    "🔌 Отключить одно из устройств",
  ]);
  expect(section.text).toContain("Подключено: 5 из 5.");

  // Владельцу пишут, что шестому не хватило места, — один раз, сколько бы оно ни обновлялось.
  const sixth = all[5] as Device;
  const before = (await user.messages()).length;
  for (let i = 0; i < 3; i++) expect((await sixth.refresh(url)).keys).toEqual([]);
  const notice = await user.waitFor("мест нет", /не хватило места: заняты все 5 из 5/, before);
  expect(labels(notice)).toContain("📱 Управление устройствами");
  await page.waitForTimeout(2_000);
  expect((await user.messages()).filter((m) => /не хватило места/.test(m.text))).toHaveLength(1);

  // Мест сверх тарифа ещё нет: удалять нечего.
  const nothing = await user.tap(section, /Удалить устройство/, /Мест сверх тарифа у вас нет/);
  expect(nothing.method, "экран меняется на месте").toBe("editMessageText");
  await user.tap(nothing, /Назад/, /Управление устройствами/);

  // Отключить: кнопка на каждое устройство, в порядке добавления.
  const list = await user.tap(section, /Отключить одно/, /Нажмите на устройство/);
  expect(labels(list).slice(0, 5)).toEqual(all.slice(0, 5).map((d, i) => `${i + 1}. ${d.model} · ${d.code}`));
  const second = all[1] as Device;
  await user.tap(list, new RegExp(`^2\\. ${second.model}`), /освобод/i);
  expect((await second.refresh(url)).keys).toEqual([]);
  await connect(url, [sixth]);

  // Повторное нажатие старой кнопки ничего не ломает.
  const stale = await user.tap(list, new RegExp(`^2\\. ${second.model}`), /Список успел измениться/);
  expect(labels(stale).filter((t) => /^\d\./.test(t))).toHaveLength(5);

  // Мест нет — «Добавить» ведёт сразу к оплате.
  const methods = await user.tap(section, /Добавить новое/, /Выберите способ оплаты/);
  expect(methods.text).toContain("29 ₽");
  const invoice = await user.ask("Способ 1 - рекомендуемый", (m) => /pay\/platega/.test(JSON.stringify(m)));
  const payUrl = /http:\/\/[\w.:]+\/pay\/platega\/[\w-]+/.exec(JSON.stringify(invoice))?.[0] ?? "";
  await page.goto(payUrl);
  await expect(bill(page, "29")).toBeVisible();
  const paidFrom = (await user.messages()).length;
  await payFromBot(payUrl);
  await user.waitFor("место добавлено", /Оплата прошла успешно/, paidFrom, 60_000);
  await connect(url, [all[6] as Device]);

  // Удалить место из подписки: следующий тариф дешевле, доступ до конца срока остаётся.
  const plansWith = await user.ask("💳 Купить подписку", (m) => m.buttons.some((b) => /30/.test(b.text)));
  const monthly = labels(plansWith).find((t) => /30/.test(t)) ?? "";
  expect((await user.ask(monthly, /Выберите способ оплаты/)).text).toContain("118 ₽");
  const again = await user.ask("📱 Управление устройствами", /Управление устройствами/);
  const drop = await user.tap(again, /Удалить устройство/, /Войдёт в следующую оплату: 1/);
  const dropped = await user.tap(drop, /Удалить одно место/, /Место удалено из подписки/);
  expect(labels(dropped)).toContain("↩️ Вернуть место");
  expect((await (all[6] as Device).refresh(url)).keys).toHaveLength(1);
  await user.ask("💳 Купить подписку", (m) => m.buttons.some((b) => /30/.test(b.text)));
  const cheaper = await user.ask(monthly, /Выберите способ оплаты/);
  expect(cheaper.text).toContain("89 ₽");
  expect(cheaper.text).not.toContain("118");

  // На сайте — тот же список и те же места.
  await page.goto("/app/devices");
  await expect(page.getByText("Подключено 6 из 6.")).toBeVisible();
  await expect(page.locator("summary", { hasText: "Убранные: 1" })).toBeVisible();
});

test("место закончилось раньше подписки: без доступа остаётся добавленное последним, владельцу пишут", async ({
  page,
}) => {
  // Места проверяет фоновая задача, раз в пять минут.
  test.setTimeout(400_000);
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await loginByTelegram(page, user);
  await buyPlan(page, 30, "89");
  const url = await linkOf(user.id);
  await sql(
    "INSERT INTO subscription_device_places (account_id, paid_until, created_payment_id) VALUES ($1, now() + interval '1 day', 'e2e')",
    user.id,
  );
  const all = iphones(6);
  await connect(url, all);
  const from = (await user.messages()).length;
  await sql(
    "UPDATE subscription_device_places SET paid_until = now() - interval '1 second' WHERE account_id = $1",
    user.id,
  );
  const notice = await user.waitFor("место закончилось", /Оплаченное место для устройства закончилось/, from, 330_000);
  expect(notice.text).toContain((all[5] as Device).model);
  expect((await (all[5] as Device).refresh(url)).keys).toEqual([]);
  expect((await (all[0] as Device).refresh(url)).keys, "остальные работают").toHaveLength(1);
  await until(
    "ключ последнего снят",
    async () =>
      (
        await sql(
          `SELECT 1 FROM vpn_device_credentials c JOIN subscription_devices d ON d.id = c.device_id
           WHERE d.account_id = $1 AND d.status = 'waiting' AND NOT c.enabled`,
          user.id,
        )
      )[0],
  );
});
