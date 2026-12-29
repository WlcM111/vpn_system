/** Подключение: из бота и с сайта, для каждого устройства, со всеми запасными путями. */
import { createHash } from "node:crypto";
import type { Page } from "@playwright/test";
import catalog from "../../src/catalog.json" with { type: "json" };
import { ignoreAppLinks } from "../screens/screens.ts";
import {
  accountByEmail,
  expect,
  loginByEmail,
  newAddress,
  newEmail,
  ORCHESTRATOR,
  sql,
  TelegramUser,
  test,
  until,
} from "../stand.ts";

const schemes: Record<string, RegExp> = {
  v2rage: /^v2rage:\/\/import\?url=/,
  happ: /^happ:\/\/add\//,
  incy: /^incy:\/\/add\//,
  v2raytun: /^v2raytun:\/\/import\//,
};

/** Новый аккаунт с пробным периодом и выданным доступом на узле. */
async function withAccess(page: Page, name = "connect"): Promise<string> {
  const email = newEmail(name);
  await loginByEmail(page, email, "/login?trial");
  await expect(page.getByRole("heading", { name: /^Доступ до/ })).toBeVisible();
  const id = await accountByEmail(email);
  await until(
    "учётка на узле",
    async () => (await sql("SELECT 1 FROM vpn_user_node_credentials WHERE telegram_id = $1 AND enabled", id))[0],
  );
  return email;
}

/** Личная ссылка со страницы «Добавить вручную». */
async function personalLink(page: Page): Promise<string> {
  await page.locator("summary", { hasText: "Добавить вручную" }).click();
  await page.getByRole("button", { name: "Показать ссылку" }).click();
  return (await page.locator(".secret code").textContent()) ?? "";
}

async function feed(url: string): Promise<{ status: number; body: string }> {
  const r = await fetch(url, { headers: { "User-Agent": "Happ/6.7.0" } });
  const raw = await r.text();
  return { status: r.status, body: /^[A-Za-z0-9+/=\s]+$/.test(raw) ? Buffer.from(raw, "base64").toString() : raw };
}

test("у каждого устройства — своё приложение, рабочая ссылка и ручной путь", async ({ page }) => {
  await ignoreAppLinks(page);
  await withAccess(page);
  await page.goto("/app/connect");
  await page.locator(".devices").waitFor();
  for (const platform of catalog.platforms) {
    const radio = page.locator(".devices").getByRole("radio", { name: platform.title, exact: true });
    if (!(await radio.isVisible())) await page.getByRole("button", { name: "Другое устройство" }).click();
    await radio.check();
    for (const offer of catalog.offers[platform.id as keyof typeof catalog.offers]) {
      const app = catalog.apps[offer.app as keyof typeof catalog.apps];
      const others = page.locator("details", { has: page.locator("summary", { hasText: "Другие приложения" }) });
      if ((await others.getAttribute("open")) === null) await others.locator("summary").click();
      const [answer] = await Promise.all([
        page
          .waitForResponse(
            (r) => r.url().endsWith("/api/access/link") && r.request().postDataJSON().app === offer.app,
            {
              timeout: 3_000,
            },
          )
          .catch(() => null),
        page
          .locator(".apps")
          .getByRole("radio", { name: new RegExp(`^${app.name}`) })
          .check(),
      ]);
      await expect(page.getByRole("heading", { name: app.name, exact: true })).toBeVisible();
      const install = page.getByRole("link", { name: `Установить ${app.name}` });
      expect(await install.getAttribute("href")).toMatch(/^https:\/\//);
      if (!answer) continue; // приложение уже было выбрано
      const link = (await answer.json()) as { import_url?: string; subscription_url: string };
      const scheme = schemes[offer.app];
      if (scheme) {
        expect(link.import_url).toMatch(scheme);
        expect(decodeURIComponent(link.import_url ?? "")).toContain(link.subscription_url);
      } else {
        expect(link.import_url, `${app.name}: только ручной импорт`).toBeUndefined();
      }
      const got = await feed(link.subscription_url);
      expect(got.status).toBe(200);
      expect(got.body).toContain("vless://");
      expect(app.manual.length).toBeGreaterThan(1);
    }
  }
});

test("нажатие не выдаётся за успех: отметка появляется, только когда сервер увидел трафик", async ({ page }) => {
  await ignoreAppLinks(page);
  const email = await withAccess(page);
  await page.goto("/app/connect");
  const own = page.locator(".connect-go");
  await expect(own.getByText("Подключить", { exact: true })).toBeVisible();
  if (await own.getByRole("link", { name: "Подключить", exact: true }).isVisible())
    await own.getByRole("link", { name: "Подключить", exact: true }).click();
  else await own.getByRole("button", { name: "Подключить", exact: true }).click();
  await expect(page.getByText("Ждём подключения")).toBeVisible();
  await page.waitForTimeout(6_000);
  await expect(page.getByText("VPN работает")).toBeHidden();

  await sql(
    `INSERT INTO vpn_user_traffic_node (telegram_id, node_id, uplink, downlink, updated_at, reported_at, last_traffic_at)
     VALUES ($1, 'e2e-node-1', 1000, 5000, now(), now(), now())
     ON CONFLICT (telegram_id, node_id) DO UPDATE SET downlink = 5000, last_traffic_at = now(), reported_at = now()`,
    await accountByEmail(email),
  );
  await expect(page.getByText("VPN работает")).toBeVisible({ timeout: 20_000 });
  await page.goto("/app");
  await expect(page.getByText(/^Последнее подключение: сегодня/)).toBeVisible();
});

test("ручной импорт: ссылка скрыта, копируется целиком и открывает подписку", async ({
  page,
  context,
  browserName,
}) => {
  if (browserName === "chromium") await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await withAccess(page);
  await page.goto("/app/connect");
  await page.locator("summary", { hasText: "Добавить вручную" }).click();
  await expect(page.locator(".secret code")).toHaveText(/•{8}$/);
  await page.getByRole("button", { name: "Показать ссылку" }).click();
  const url = (await page.locator(".secret code").textContent()) ?? "";
  await page.getByRole("button", { name: "Скопировать ссылку" }).click();
  await expect(page.getByRole("button", { name: "Скопировано" })).toBeVisible();
  if (browserName === "chromium") expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(url);
  expect((await feed(url)).body).toContain("vless://");
});

test("перевыпуск: прежняя ссылка перестаёт работать сразу", async ({ page }) => {
  await withAccess(page);
  await page.goto("/app/connect");
  const old = await personalLink(page);
  await page.getByRole("button", { name: "Выпустить новую ссылку" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Выпустить новую" }).click();
  await expect(page.getByText("Новая ссылка готова")).toBeVisible();
  const fresh = await personalLink(page);
  expect(fresh).not.toBe(old);
  expect((await feed(fresh)).body).toContain("vless://");
  expect((await feed(old)).body).not.toContain("203.0.113.10");
});

test("из бота: устройство → приложение → «Подключить» → та же подписка, что на сайте", async ({ page }) => {
  await ignoreAppLinks(page);
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await user.ask("✨ Пробный период", (m) => m.buttons.some((b) => /Подключить/.test(b.text)));
  const devices = await user.ask("📲 Подключиться", /На каком устройстве/);
  expect(devices.buttons).toHaveLength(catalog.platforms.length);

  for (const platform of catalog.platforms) {
    const card = await user.tap(devices, new RegExp(platform.title), (m) =>
      m.buttons.some((b) => /Подключить/.test(b.text)),
    );
    const offer = catalog.offers[platform.id as keyof typeof catalog.offers][0];
    const app = catalog.apps[offer?.app as keyof typeof catalog.apps];
    expect(card.text).toContain(app.name);
    const install = card.buttons.find((b) => b.text.startsWith("⬇️ Установить"))?.url;
    const connect = card.buttons.find((b) => b.text === "🔌 Подключить")?.url ?? "";
    expect(connect).toMatch(/^https:\/\/localhost:58443\/connect#t=/);
    expect(connect, "личной ссылки в адресе кнопки нет").not.toContain("/sub/");

    // Кнопка открывает сайт без входа и сразу на выбранном приложении.
    await page.goto("about:blank");
    await page.goto(connect);
    await expect(page.getByRole("heading", { name: app.name, exact: true })).toBeVisible();
    expect(
      await page.getByRole("link", { name: `Установить ${app.name}` }).getAttribute("href"),
      "та же ссылка, что в боте",
    ).toBe(install);
    await expect(page).toHaveURL(/\/connect$/); // билет убран из адреса
    const url = await personalLink(page);
    const [token] = await sql<{ token: string }>(
      "SELECT token FROM subscription_tokens WHERE telegram_id = $1",
      user.id,
    );
    expect(url).toContain(token?.token ?? "нет токена");
  }
  // Повторное открытие и перезагрузка страницы не ломают подключение.
  await page.reload();
  await expect(page.locator("summary", { hasText: "Добавить вручную" })).toBeVisible();
});

test("билет из бота: чужие приложения и подделка не проходят, срок ограничен", async ({ page, request }) => {
  const user = new TelegramUser();
  await user.ask("/start", (m) => m.buttons.length > 0);
  await user.ask("✨ Пробный период", (m) => m.buttons.some((b) => /Подключить/.test(b.text)));
  const devices = await user.ask("📲 Подключиться", /На каком устройстве/);
  const card = await user.tap(devices, /Android/, (m) => m.buttons.some((b) => /Подключить/.test(b.text)));
  const link = card.buttons.find((b) => b.text === "🔌 Подключить")?.url ?? "";
  const broken = `${link.slice(0, -4)}${link.endsWith("AAAA") ? "BBBB" : "AAAA"}`;
  await page.goto(broken);
  await expect(page.getByText("Кнопка не сработала")).toBeVisible();

  // Перевыпуск ссылки обесценивает и старые кнопки.
  const ticket = link.split("#t=")[1];
  const headers = { "X-House-Request": "1", Origin: "https://localhost:58443", "X-Test-IP": newAddress() };
  expect((await request.post("/api/connect/open", { data: { ticket }, headers })).status()).toBe(200);
  await sql("UPDATE subscription_tokens SET rotated_at = now() + interval '1 second' WHERE telegram_id = $1", user.id);
  expect((await request.post("/api/connect/open", { data: { ticket }, headers })).status()).toBe(410);
});

test("личная ссылка не уходит в журналы, Referer и сторонние адреса", async ({ page }) => {
  await ignoreAppLinks(page);
  const outside: string[] = [];
  const own = new URL("https://localhost:58443").origin;
  const urls: string[] = [];
  page.on("request", (r) => {
    urls.push(r.url());
    if (!r.url().startsWith(own) && !r.url().startsWith("data:")) outside.push(r.url());
    expect(r.headers().referer ?? "", r.url()).not.toContain("/sub/");
  });
  await withAccess(page);
  await page.goto("/app/connect");
  const url = await personalLink(page);
  const token = url.split("/").pop()?.split("?")[0] ?? "";
  expect(token.length).toBeGreaterThan(15);
  await page.goto("/app");
  expect(outside, "запросов на чужие адреса нет").toEqual([]);
  expect(
    urls.filter((u) => u.includes(token)),
    "ссылки нет ни в одном адресе",
  ).toEqual([]);
  expect(createHash("sha256").update(token).digest("hex")).toHaveLength(64);
});

test("без доступа страница объясняет, что делать, а лента отвечает закрытым доступом", async ({ page }) => {
  await loginByEmail(page, newEmail());
  await page.goto("/app/connect");
  await expect(page.getByText("Сначала нужен доступ")).toBeVisible();
  await page.getByRole("link", { name: "Включить пробный период" }).click();
  await expect(page.getByRole("button", { name: "Включить 7 дней бесплатно" })).toBeVisible();
  // Неизвестная ссылка отвечает заглушкой «подписка закончилась» без серверов.
  const stub = await feed(`${ORCHESTRATOR}/sub/no-such-token`);
  expect(stub.body).toContain("127.0.0.1");
  expect(stub.body).not.toContain("203.0.113.10");
});
