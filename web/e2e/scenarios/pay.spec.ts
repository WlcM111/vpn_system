/** Оплата на сайте — только Platega. Стаб повторяет контракт провайдера, деньги не участвуют. */
import type { Page } from "@playwright/test";
import {
  accountByEmail,
  BILLING,
  expect,
  loginByEmail,
  me,
  newAddress,
  newEmail,
  setPayment,
  setPlategaMode,
  sql,
  test,
  until,
} from "../stand.ts";

const DAY = 86_400_000;

interface Order {
  order_id: string;
  payment_id: string;
  status: string;
}

async function lastOrder(email: string): Promise<Order> {
  const id = await accountByEmail(email);
  return until("заказ создан", async () => {
    const [row] = await sql<Order & Record<string, unknown>>(
      "SELECT order_id, payment_id, status FROM payments WHERE telegram_id = $1 AND payment_id <> '' ORDER BY created_at DESC LIMIT 1",
      id,
    );
    return row;
  });
}

const grants = async (order: Order) =>
  (await sql("SELECT 1 FROM subscription_grants WHERE business_key = $1", order.payment_id)).length;

async function choose(page: Page, days: number): Promise<void> {
  await page.goto("/app/plans");
  await page.getByRole("button", { name: `Оплатить ${days} дней` }).click();
}

const callback = (body: object, secret = "e2e-platega-secret") =>
  fetch(`${BILLING}/webhooks/platega`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-MerchantId": "00000000-0000-4000-8000-0000000e2e00",
      "X-Secret": secret,
    },
    body: JSON.stringify({ currency: "RUB", paymentMethod: 2, status: "CONFIRMED", ...body }),
  });

test("оплатил → доступ включился ровно один раз, запись видна в истории", async ({ page, context }) => {
  const email = newEmail("pay");
  await loginByEmail(page, email);
  await choose(page, 90);
  await expect(page.getByRole("heading", { name: "Platega, тестовая оплата" })).toBeVisible();
  await expect(page.getByText("249")).toBeVisible();
  await page.getByRole("button", { name: "Оплатить" }).click();

  await expect(page).toHaveURL(/\/app\/pay\//);
  await expect(page.getByText(/^Готово: доступ до/)).toBeVisible({ timeout: 30_000 });
  const { access } = await me(context);
  expect(access?.state).toBe("active");
  expect(Math.round((Date.parse(access?.until ?? "") - Date.now()) / DAY)).toBe(90);

  // Повторные и поздние уведомления дней не добавляют.
  const order = await lastOrder(email);
  for (let i = 0; i < 3; i++)
    expect((await callback({ id: order.payment_id, amount: 249, payload: order.order_id })).status).toBe(200);
  await page.waitForTimeout(2_000);
  expect(await grants(order)).toBe(1);
  expect((await me(context)).access?.until).toBe(access?.until);

  await page.goto("/app/history");
  await expect(page.getByRole("heading", { name: "Подписка на 90 дней" })).toBeVisible();
  await expect(page.getByText("Оплачено", { exact: true })).toBeVisible();
  await expect(page.getByText(/Platega, сайт/)).toBeVisible();
});

test("вернулся без оплаты: доступа нет, к оплате можно вернуться, отказ виден", async ({ page, context }) => {
  const email = newEmail("pay");
  await loginByEmail(page, email);
  await choose(page, 30);
  await page.getByRole("button", { name: "Вернуться без оплаты" }).click();
  await expect(page.getByText("Ждём подтверждения")).toBeVisible();
  expect((await me(context)).access?.state, "возврат браузера не подтверждает оплату").toBe("none");

  // Из истории заказ открывается заново.
  await page.goto("/app/history");
  await page.getByRole("link", { name: "Продолжить оплату" }).click();
  await page.getByRole("link", { name: "Вернуться к оплате" }).click();
  await page.getByRole("button", { name: "Отказаться" }).click();
  await expect(page.getByText("Платёж отменён")).toBeVisible({ timeout: 30_000 });
  expect((await me(context)).access?.state).toBe("none");

  await page.getByRole("button", { name: "Попробовать ещё раз" }).click();
  await expect(page.getByRole("heading", { name: "Platega, тестовая оплата" })).toBeVisible();
});

test("поддельное, преждевременное и неверное по сумме уведомления доступ не дают", async ({ page, context }) => {
  const email = newEmail("pay");
  await loginByEmail(page, email);
  await choose(page, 30);
  await page.getByRole("button", { name: "Вернуться без оплаты" }).click();
  const order = await lastOrder(email);

  expect((await callback({ id: order.payment_id, amount: 89, payload: order.order_id }, "wrong")).status).toBe(401);
  // Ключ верный, но у провайдера платёж не подтверждён.
  expect((await callback({ id: order.payment_id, amount: 89, payload: order.order_id })).status).toBe(200);
  await page.waitForTimeout(3_000);
  expect((await me(context)).access?.state).toBe("none");

  // Провайдер подтвердил другую сумму: доступ не выдаётся, разбирается оператор.
  await setPayment("platega", order.payment_id, "CONFIRMED", "1");
  await callback({ id: order.payment_id, amount: 1, payload: order.order_id });
  await expect(page.getByText("Платёж проверяет поддержка")).toBeVisible({ timeout: 30_000 });
  expect(await grants(order)).toBe(0);
  expect((await me(context)).access?.state).toBe("none");
});

test("уведомление потерялось: оплату находит сверка", async ({ page, context }) => {
  const email = newEmail("pay");
  await loginByEmail(page, email);
  await choose(page, 30);
  await page.getByRole("button", { name: "Вернуться без оплаты" }).click();
  await expect(page.getByText("Ждём подтверждения")).toBeVisible();
  const { payment_id } = await lastOrder(email);
  await setPayment("platega", payment_id, "CONFIRMED");
  // Сверка проверяет заказ через несколько минут — переводим его часы.
  await sql("UPDATE payments SET next_check_at = now() WHERE payment_id = $1", payment_id);
  await expect(page.getByText(/^Готово: доступ до/)).toBeVisible({ timeout: 60_000 });
  expect((await me(context)).access?.state).toBe("active");
});

test("Platega отклонила запрос или не ответила: заказ честно показан, повтор возможен", async ({ page }) => {
  const email = newEmail("pay");
  await loginByEmail(page, email);
  await setPlategaMode(email, "error");
  await choose(page, 30);
  await expect(page.getByText(/Счёт не создан|Оплата сейчас недоступна/)).toBeVisible({ timeout: 30_000 });
  await setPlategaMode(email, "drop");
  await choose(page, 30);
  await expect(page.getByText("Счёт не создан")).toBeVisible({ timeout: 40_000 });
  await setPlategaMode(email, "ok");
  await page.getByRole("button", { name: "Попробовать ещё раз" }).click();
  await expect(page.getByRole("heading", { name: "Platega, тестовая оплата" })).toBeVisible();
});

test("двойное нажатие создаёт один заказ", async ({ page }) => {
  const email = newEmail("pay");
  await loginByEmail(page, email);
  await page.goto("/app/plans");
  await page.getByRole("button", { name: "Оплатить 30 дней" }).dblclick();
  await expect(page.getByRole("heading", { name: "Platega, тестовая оплата" })).toBeVisible();
  const id = await accountByEmail(email);
  expect(await sql("SELECT 1 FROM payments WHERE telegram_id = $1", id)).toHaveLength(1);
});

test("чужой заказ не виден, другой способ и канал с сайта недоступны", async ({ page, context, browser }) => {
  const email = newEmail("pay");
  await loginByEmail(page, email);
  await choose(page, 30);
  const order = await lastOrder(email);

  const other = await browser.newContext({ ignoreHTTPSErrors: true, extraHTTPHeaders: { "X-Test-IP": newAddress() } });
  const stranger = await other.newPage();
  await loginByEmail(stranger, newEmail("stranger"));
  await stranger.goto(`/app/pay/${order.order_id}`);
  await expect(stranger.getByText("Такого заказа нет")).toBeVisible();
  expect((await other.request.get(`/api/checkout/${order.order_id}`)).status()).toBe(404);

  const headers = { "X-House-Request": "1", Origin: "https://localhost:58443" };
  const attempts = [
    { plan_code: "monthly_30d", provider: "yookassa" },
    { plan_code: "monthly_30d", payment_provider: "yookassa", channel: "bot" },
    { plan_code: "monthly_30d", amount: "1" },
    { plan_code: "monthly_30d", telegram_id: 1 },
    { plan_code: "free" },
  ];
  for (const data of attempts) {
    expect((await context.request.post("/api/checkout", { data, headers })).status(), JSON.stringify(data)).toBe(400);
  }
  await other.close();
});
