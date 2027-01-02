import { defineConfig, devices } from "@playwright/test";

/**
 * Проверки сайта в браузерах на сквозном стенде: make e2e-up, затем make e2e-web.
 *
 * scenarios — сценарии от начала до конца с настоящими сервисами стенда.
 * screens   — экраны и состояния: снимки, геометрия, доступность, нажатия.
 *             Данные API в них подставлены, чтобы картинка была постоянной.
 */
const iphone = devices["iPhone 15"];
/** Снимки на всех размерах делает Chromium, другие движки — на трёх. */
const otherSizes = /sizes\.spec\.ts (?!360x780|768x1024|1366x768)/;

export default defineConfig({
  testDir: "e2e",
  globalSetup: "./e2e/setup.ts",
  snapshotPathTemplate: "e2e/__screenshots__/{arg}{ext}",
  timeout: 90_000,
  expect: { timeout: 15_000 },
  fullyParallel: true,
  forbidOnly: Boolean(process.env.CI),
  retries: 0,
  workers: 2,
  reporter: [["list"], ["json", { outputFile: "test-results/report.json" }]],
  use: {
    baseURL: process.env.E2E_BASE_URL ?? "https://localhost:58443",
    ignoreHTTPSErrors: true,
    locale: "ru-RU",
    timezoneId: "Europe/Moscow",
    trace: "retain-on-failure",
  },
  projects: [
    {
      name: "scenarios-chromium",
      testMatch: /scenarios\/.*\.spec\.ts/,
      testIgnore: /promo\.spec\.ts/,
      use: { ...devices["Desktop Chrome"] },
    },
    {
      name: "scenarios-webkit",
      testMatch: /scenarios\/(account|connect|devices|merge|pay)\.spec\.ts/,
      use: { ...iphone },
    },
    {
      name: "scenarios-firefox",
      testMatch: /scenarios\/(account|connect|devices|merge|pay)\.spec\.ts/,
      use: { ...devices["Desktop Firefox"] },
    },
    { name: "screens-chromium", testMatch: /screens\/.*\.spec\.ts/, use: { browserName: "chromium" } },
    // Все кнопки: WebKit — на телефоне, Firefox — на компьютере, Chromium — и там и там.
    {
      name: "screens-webkit",
      testMatch: /screens\/(layout|keyboard|menu|resize|clicks|sizes)\.spec\.ts/,
      grepInvert: [/clicks\.spec\.ts desktop/, otherSizes],
      use: { browserName: "webkit" },
    },
    {
      name: "screens-firefox",
      testMatch: /screens\/(layout|keyboard|menu|resize|clicks|sizes)\.spec\.ts/,
      grepInvert: [/clicks\.spec\.ts phone/, otherSizes],
      use: { browserName: "firefox" },
    },
    // Те же эталоны без анимаций: движение не оставляет следов на странице.
    {
      name: "screens-calm",
      testMatch: /screens\/shots\.spec\.ts/,
      use: { browserName: "chromium", contextOptions: { reducedMotion: "reduce" } },
    },
    // Акция действует на весь стенд сразу, поэтому проверяется отдельно: make e2e-web
    // запускает этот проект после остальных.
    { name: "promo", testMatch: /scenarios\/promo\.spec\.ts/, workers: 1, use: { ...devices["Desktop Chrome"] } },
    // Замер скорости: одна страница за раз, без соседних проверок.
    { name: "vitals", testMatch: /vitals\.spec\.ts/, workers: 1, use: { browserName: "chromium" } },
  ],
});
