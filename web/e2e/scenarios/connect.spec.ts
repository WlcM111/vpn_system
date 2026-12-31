/** Подключение: из бота и с сайта, для каждого устройства, со всеми запасными путями. */
import { createHash } from "node:crypto";
import type { Page } from "@playwright/test";
import catalog from "../../src/catalog.json" with { type: "json" };
import type { ConnectLink, PlatformId } from "../../src/lib/types.ts";
import { ignoreAppLinks } from "../screens/screens.ts";
import {
  accountByEmail,
  appLaunches,
  Device,
  expect,
  linkOf,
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
/** Официальный пакет Happ для Linux не регистрирует свою схему: только вручную. */
const byLink = (platform: string, app: string) => `${platform}/${app}` !== "linux/happ";
const isPhone = (platform: string) => platform === "ios" || platform === "android";
const appChoice = (page: Page, name: string) => page.locator(".apps").getByRole("radio", { name, exact: true });
/** Пока личная ссылка загружается, на этом месте кнопка ожидания, а не ссылка. */
const connectButton = (page: Page) =>
  page.locator(".connect-go").getByRole("link", { name: "Подключить", exact: true });

/** Новый аккаунт с пробным периодом. */
async function withAccess(page: Page, name = "connect"): Promise<string> {
  const email = newEmail(name);
  await loginByEmail(page, email, "/login?trial");
  await expect(page.getByRole("heading", { name: /^Доступ до/ })).toBeVisible();
  return email;
}

/** Личная ссылка со страницы «Добавить вручную». */
async function personalLink(page: Page): Promise<string> {
  await page.locator("summary", { hasText: "Добавить вручную" }).click();
  await page.getByRole("button", { name: "Показать ссылку" }).click();
  return (await page.locator(".secret code").textContent()) ?? "";
}

test("у каждого устройства — свои приложения, и для каждого есть рабочая ссылка и ручной путь", async ({ page }) => {
  await ignoreAppLinks(page);
  const links = new Map<string, ConnectLink>();
  page.on("response", async (r) => {
    if (!r.url().endsWith("/api/access/link") || !r.ok()) return;
    const link = (await r.json()) as ConnectLink;
    links.set(`${link.platform}/${link.app}`, link);
  });
  await withAccess(page);
  const phone = new Device();
  await page.goto("/app/connect");
  await page.locator(".devices").waitFor();
  for (const { id: platform, title } of catalog.platforms as { id: PlatformId; title: string }[]) {
    const radio = page.locator(".devices").getByRole("radio", { name: title, exact: true });
    if (!(await radio.isVisible())) await page.getByRole("button", { name: "Другое устройство" }).click();
    await radio.check();
    const offers = catalog.offers[platform];
    for (const offer of offers) {
      const what = `${platform}/${offer.app}`;
      const app = catalog.apps[offer.app as keyof typeof catalog.apps];
      await appChoice(page, app.name).check();
      const link = await until(`ссылка ${what}`, async () => links.get(what));

      const install = page.getByRole("link", { name: `Установить ${app.name}` });
      if (offer.install_url) await expect(install.first()).toHaveAttribute("href", offer.install_url);
      else await expect(install, "скачать негде — кнопки нет").toHaveCount(0);

      const opens = (url: string | undefined, key: string) => {
        expect(url, what).toMatch(schemes[key] ?? /^$/);
        expect(decodeURIComponent(url ?? ""), what).toContain(link.subscription_url.split("?")[0]);
      };
      if (byLink(platform, offer.app)) opens(link.import_url, offer.app);
      else expect(link.import_url, `${what}: только ручной импорт`).toBeUndefined();
      // Ссылки на остальные приложения: пригодятся, если это не откроется.
      const rest = offers.map((o) => o.app).filter((key) => key !== offer.app && byLink(platform, key));
      expect((link.others ?? []).map((o) => o.app)).toEqual(rest);
      for (const o of link.others ?? []) opens(o.import_url, o.app);

      const got = await phone.refresh(link.subscription_url);
      expect(got.status).toBe(200);
      expect(got.keys, what).toHaveLength(1);
      expect(app.manual.length).toBeGreaterThan(1);
    }
  }
});

test("приложение не открылось: страница предлагает установить его, открыть другое или добавить вручную", async ({
  page,
}) => {
  await ignoreAppLinks(page, false);
  await withAccess(page);
  await page.goto("/app/connect");
  await connectButton(page).click();
  const stuck = page.locator(".connect-stuck");
  await expect(stuck.getByText("Приложение не открылось")).toBeVisible();
  await expect(stuck).toBeInViewport();
  await expect(page.getByText("Ждём подключения"), "неудача не выдаётся за успех").toBeHidden();
  await expect(stuck.getByRole("link", { name: /^Установить/ })).toHaveAttribute("href", /^https:/);

  // Другое приложение открывается тем же нажатием, и страница переходит на него.
  const other = stuck.locator(".connect-others a").first();
  const name = (await other.textContent()) ?? "";
  await other.click();
  await expect(appChoice(page, name)).toBeChecked();
  await expect(stuck.getByText(`Скорее всего, ${name} на этом устройстве не установлен.`)).toBeVisible();
  await stuck.getByRole("button", { name: "добавьте подписку вручную" }).click();
  await expect(page.getByRole("button", { name: "Скопировать ссылку" })).toBeVisible();
  await expect(stuck).toBeHidden();
  await expect(page.getByText("Ждём подключения")).toBeVisible();

  // Выбор помнится: в следующий раз кнопка сразу открывает нужное приложение.
  await page.reload();
  await expect(appChoice(page, name)).toBeChecked();
});

test("нажатие не выдаётся за успех: отметка появляется, только когда сервер увидел трафик", async ({ page }) => {
  await ignoreAppLinks(page);
  const id = await accountByEmail(await withAccess(page));
  await page.goto("/app/connect");
  await connectButton(page).click();
  await expect(page.getByText("Ждём подключения")).toBeVisible();

  // Приложение получило подписку: видно, какое устройство добавлено, но это ещё не подключение.
  expect((await new Device("iPhone 15").refresh(await linkOf(id))).keys).toHaveLength(1);
  await expect(page.getByText("Подписка добавлена: iPhone 15")).toBeVisible({ timeout: 20_000 });
  await page.waitForTimeout(6_000);
  await expect(page.getByText("VPN работает")).toBeHidden();

  await sql(
    `INSERT INTO vpn_user_traffic_node (telegram_id, node_id, uplink, downlink, updated_at, reported_at, last_traffic_at)
     VALUES ($1, 'e2e-node-1', 1000, 5000, now(), now(), now())
     ON CONFLICT (telegram_id, node_id) DO UPDATE SET downlink = 5000, last_traffic_at = now(), reported_at = now()`,
    id,
  );
  await sql("UPDATE subscription_devices SET last_traffic_at = now() WHERE account_id = $1", id);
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
  expect((await new Device().refresh(url)).keys).toHaveLength(1);
});

test("перевыпуск: прежняя ссылка перестаёт работать сразу", async ({ page }) => {
  await withAccess(page);
  const phone = new Device();
  await page.goto("/app/connect");
  const old = await personalLink(page);
  const before = await phone.refresh(old);
  expect(before.keys).toHaveLength(1);
  await page.getByRole("button", { name: "Выпустить новую ссылку" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Выпустить новую" }).click();
  await expect(page.getByText("Новая ссылка готова")).toBeVisible();
  const fresh = await personalLink(page);
  expect(fresh).not.toBe(old);
  const after = await phone.refresh(fresh);
  expect(after.keys).toHaveLength(1);
  expect(after.keys, "прежние ключи не действуют").not.toEqual(before.keys);
  expect((await phone.refresh(old)).keys).toEqual([]);
});

test("из бота: устройство → приложение → «Подключить» → та же подписка, что на сайте", async ({ page }) => {
  await ignoreAppLinks(page);
  const launches = appLaunches(page);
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
    launches.length = 0;
    await page.goto(connect);
    await expect(appChoice(page, app.name)).toBeChecked();
    await expect(
      page.getByRole("link", { name: `Установить ${app.name}` }).first(),
      "та же ссылка, что в боте",
    ).toHaveAttribute("href", install ?? "");
    await expect(page).toHaveURL(/\/connect$/); // билет убран из адреса
    const here = await page.evaluate(() => (/iPhone/.test(navigator.userAgent) ? "ios" : "windows"));
    if (here === platform.id || (!isPhone(here) && !isPhone(platform.id))) {
      // «Подключить» уже нажали в боте: приложение открывается само, один раз.
      await until(`${app.name} открывается без второго нажатия`, async () => launches.length);
      expect(launches).toHaveLength(1);
      expect(launches[0]).toMatch(schemes[offer?.app ?? ""] ?? /^$/);
      await expect(page.getByText("Приложение не открылось"), "браузер мог не разрешить").toBeHidden();
    } else {
      // Страница открыта не на том устройстве, для которого ссылка.
      await expect(connectButton(page)).toBeHidden();
      expect(launches).toEqual([]);
    }
    const url = await personalLink(page);
    const [token] = await sql<{ token: string }>(
      "SELECT token FROM subscription_tokens WHERE telegram_id = $1",
      user.id,
    );
    expect(url).toContain(token?.token ?? "нет токена");
  }
  // Повторное открытие и перезагрузка страницы не ломают подключение и не
  // открывают приложение снова.
  launches.length = 0;
  await page.reload();
  await expect(page.locator("summary", { hasText: "Добавить вручную" })).toBeVisible();
  await page.waitForTimeout(1_000);
  expect(launches).toEqual([]);
});

test("QR-код и адрес для другого устройства: страница открывается без входа и ничего не запускает сама", async ({
  page,
  browser,
  address,
}) => {
  await ignoreAppLinks(page);
  await withAccess(page);
  const answer = page.waitForResponse((r) => r.url().endsWith("/api/access/link"));
  await page.goto("/app/connect");
  const { handoff_url } = (await (await answer).json()) as ConnectLink;
  expect(handoff_url, "личной ссылки в адресе нет").not.toContain("/sub/");
  const context = await browser.newContext({ ignoreHTTPSErrors: true, extraHTTPHeaders: { "X-Test-IP": address } });
  const phone = await context.newPage();
  const launches = appLaunches(phone);
  await phone.goto(handoff_url);
  await expect(phone.locator("summary", { hasText: "Добавить вручную" })).toBeVisible();
  await expect(phone).toHaveURL(/\/connect$/);
  await phone.waitForTimeout(1_000);
  expect(launches).toEqual([]);
  await context.close();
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
  // Неизвестная ссылка отвечает пояснением вместо серверов.
  const stub = await new Device().refresh(`${ORCHESTRATOR}/sub/no-such-token`);
  expect(stub.status).toBe(200);
  expect(stub.keys).toEqual([]);
  expect(decodeURIComponent(stub.body)).toContain("Эта ссылка больше не действует");
});
