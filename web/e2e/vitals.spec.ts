/**
 * Лабораторный замер скорости production-сборки: LCP, CLS, отклик на нажатия.
 * Это не полевые данные: INP на 75-м процентиле дают только настоящие
 * посетители. Запускать отдельно от других проверок: npm run e2e:vitals.
 */
import { writeFileSync } from "node:fs";
import type { Browser, Page } from "@playwright/test";
import { expect, loginByEmail, newAddress, newEmail, test } from "./stand.ts";

interface Profile {
  viewport: { width: number; height: number };
  deviceScaleFactor: number;
  mobile: boolean;
  /** Во сколько раз замедлен процессор. */
  cpu: number;
  /** Мбит/с и задержка туда и обратно, мс. */
  down: number;
  up: number;
  rtt: number;
}

const profiles: Record<string, Profile> = {
  телефон: {
    viewport: { width: 390, height: 844 },
    deviceScaleFactor: 3,
    mobile: true,
    cpu: 4,
    down: 1.6,
    up: 0.75,
    rtt: 150,
  },
  компьютер: {
    viewport: { width: 1440, height: 900 },
    deviceScaleFactor: 1,
    mobile: false,
    cpu: 1,
    down: 10,
    up: 10,
    rtt: 40,
  },
};
const RUNS = Number(process.env.VITALS_RUNS ?? 5);

interface Vitals {
  lcp: number;
  what: string;
  cls: number;
  fcp: number;
  ttfb: number;
  blocked: number;
  inp: number;
  bytes: number;
}

/** Нажатия, по которым меряется отклик. */
const actions: Record<string, (page: Page) => Promise<void>> = {
  "/": async (page) => {
    for (const name of ["Гостиница", "Аэропорт", "Дома"]) await page.getByRole("button", { name, exact: true }).click();
    await page.locator(".faq summary, #faq summary").first().click();
    await page.locator("#how .devices label").nth(1).click();
  },
  "/login": async (page) => {
    await page.getByRole("radio", { name: "Через Telegram" }).check({ force: true });
    await page.getByLabel("Имя в Telegram").pressSequentially("anna_petrova");
    await page.getByRole("radio", { name: "По почте" }).check({ force: true });
    await page.getByLabel("Почта", { exact: true }).pressSequentially("anna");
  },
  "/app": async (page) => {
    await page.getByRole("link", { name: "Тарифы", exact: true }).click();
    await page.getByRole("link", { name: "Друзья", exact: true }).click();
    await page.getByRole("link", { name: "Настройки", exact: true }).click();
  },
  "/app/connect": async (page) => {
    await page.locator("summary", { hasText: "Другие приложения" }).click();
    await page.locator(".apps label").nth(1).click();
    await page.locator("summary", { hasText: "Добавить вручную" }).click();
    await page.getByRole("button", { name: "Показать ссылку" }).click();
  },
};

async function measure(browser: Browser, profile: Profile, path: string, state: string | undefined): Promise<Vitals> {
  const context = await browser.newContext({
    baseURL: process.env.E2E_BASE_URL ?? "https://localhost:58443",
    ignoreHTTPSErrors: true,
    locale: "ru-RU",
    timezoneId: "Europe/Moscow",
    viewport: profile.viewport,
    deviceScaleFactor: profile.deviceScaleFactor,
    isMobile: profile.mobile,
    hasTouch: profile.mobile,
    extraHTTPHeaders: { "X-Test-IP": newAddress() },
    ...(state ? { storageState: JSON.parse(state) } : {}),
  });
  const page = await context.newPage();
  const cdp = await context.newCDPSession(page);
  await cdp.send("Network.enable");
  await cdp.send("Network.setCacheDisabled", { cacheDisabled: false });
  await cdp.send("Network.emulateNetworkConditions", {
    offline: false,
    latency: profile.rtt,
    downloadThroughput: (profile.down * 1e6) / 8,
    uploadThroughput: (profile.up * 1e6) / 8,
  });
  await cdp.send("Emulation.setCPUThrottlingRate", { rate: profile.cpu });
  let bytes = 0;
  cdp.on("Network.loadingFinished", (e) => {
    bytes += e.encodedDataLength;
  });
  await page.addInitScript(() => {
    const v = { lcp: 0, what: "", cls: 0, blocked: 0, inp: 0 };
    Object.assign(window, { vitals: v });
    const watch = (type: string, use: (e: PerformanceEntry) => void, more = {}) =>
      new PerformanceObserver((list) => list.getEntries().forEach(use)).observe({ type, buffered: true, ...more });
    watch("largest-contentful-paint", (e) => {
      const { element } = e as PerformanceEntry & { element?: Element };
      v.lcp = e.startTime;
      v.what = `${element?.tagName ?? "?"} ${(element?.textContent ?? "").trim().slice(0, 40)}`;
    });
    watch("layout-shift", (e) => {
      const shift = e as PerformanceEntry & { hadRecentInput: boolean; value: number };
      if (!shift.hadRecentInput) v.cls += shift.value;
    });
    watch("longtask", (e) => {
      v.blocked += Math.max(0, e.duration - 50);
    });
    watch(
      "event",
      (e) => {
        if ((e as PerformanceEntry & { interactionId: number }).interactionId) v.inp = Math.max(v.inp, e.duration);
      },
      { durationThreshold: 16 },
    );
  });
  await page.goto(path, { waitUntil: "load" });
  await page.waitForTimeout(1500);
  const loaded = bytes;
  await actions[path]?.(page);
  await page.waitForTimeout(500);
  const found = await page.evaluate(() => {
    const [nav] = performance.getEntriesByType("navigation") as PerformanceNavigationTiming[];
    const fcp = performance.getEntriesByName("first-contentful-paint")[0]?.startTime ?? 0;
    return { ...(window as unknown as { vitals: Vitals }).vitals, fcp, ttfb: nav?.responseStart ?? 0 };
  });
  await context.close();
  return { ...found, bytes: loaded };
}

const middle = (values: number[]) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)] ?? 0;

test("скорость и устойчивость страниц", async ({ browser, page, context }) => {
  test.setTimeout(900_000);
  await loginByEmail(page, newEmail("vitals"), "/login?trial");
  await expect(page.getByRole("heading", { level: 1 })).toContainText("Доступ до");
  const state = JSON.stringify(await context.storageState());
  const rows: Record<string, string | number>[] = [];
  const over: string[] = [];
  for (const [name, profile] of Object.entries(profiles)) {
    for (const path of Object.keys(actions)) {
      const runs: Vitals[] = [];
      for (let i = 0; i < RUNS; i++)
        runs.push(await measure(browser, profile, path, path.startsWith("/app") ? state : undefined));
      const of = (key: keyof Vitals) => runs.map((r) => Number(r[key]));
      const row = {
        профиль: name,
        страница: path,
        "LCP, мс": Math.round(middle(of("lcp"))),
        "LCP худший": Math.round(Math.max(...of("lcp"))),
        CLS: Number(Math.max(...of("cls")).toFixed(4)),
        "отклик, мс": Math.round(middle(of("inp"))),
        "отклик худший": Math.round(Math.max(...of("inp"))),
        "FCP, мс": Math.round(middle(of("fcp"))),
        "TTFB, мс": Math.round(middle(of("ttfb"))),
        "блокировка, мс": Math.round(middle(of("blocked"))),
        "загружено, КБ": Math.round(middle(of("bytes")) / 1024),
        "элемент LCP": runs[0]?.what ?? "",
      };
      rows.push(row);
      if (row["LCP худший"] > 2500) over.push(`${name} ${path}: LCP ${row["LCP худший"]} мс`);
      if (row.CLS > 0.1) over.push(`${name} ${path}: CLS ${row.CLS}`);
      if (row["отклик худший"] > 200) over.push(`${name} ${path}: отклик ${row["отклик худший"]} мс`);
    }
  }
  writeFileSync(
    "test-results/vitals.json",
    JSON.stringify({ browser: browser.version(), runs: RUNS, profiles, rows }, null, 2),
  );
  console.table(rows);
  expect(over).toEqual([]);
});
