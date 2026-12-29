/**
 * Окно меняется на ходу: плавное сужение и расширение, поворот, экранная
 * клавиатура, плотность пикселей. Введённое, фокус, выбор и открытый диалог
 * остаются на месте.
 */
import type { Page } from "@playwright/test";
import { expect, test } from "../stand.ts";
import { openScreen, type Screen, screens, settle } from "./screens.ts";

const byId = (id: string): Screen => {
  const found = screens.find((s) => s.id === id);
  if (!found) throw new Error(id);
  return found;
};

const sideways = (page: Page) =>
  page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);

/** Туда и обратно мелким шагом; возвращает ширины, на которых появилась прокрутка вбок. */
async function sweep(page: Page, height = 1200): Promise<number[]> {
  const bad: number[] = [];
  const widths: number[] = [];
  for (let w = 320; w <= 2560; w += w < 1200 ? 4 : 16) widths.push(w);
  for (const width of [...widths, ...widths.reverse()]) {
    await page.setViewportSize({ width, height });
    if ((await sideways(page)) > 0) bad.push(width);
  }
  return bad;
}

// Окно меняется сотни раз за секунды, и Firefox предупреждает, что перестал
// подправлять прокрутку. К странице это не относится: люди окно так не меняют.
test.afterEach(({ problems }) => {
  const kept = problems.filter((text) => !text.includes("Scroll anchoring was disabled"));
  problems.splice(0, problems.length, ...kept);
});

for (const id of ["home", "help", "app-trial", "plans", "connect-manual", "history", "friends", "settings-long"]) {
  test(`плавное изменение ширины: ${id}`, async ({ page }) => {
    test.setTimeout(180_000);
    await openScreen(page, byId(id));
    expect(await sweep(page)).toEqual([]);
  });
}

test("вход: введённая почта, фокус и шаг с кодом переживают изменение окна", async ({ page }) => {
  test.setTimeout(180_000);
  await openScreen(page, byId("login"));
  const email = page.getByLabel("Почта", { exact: true });
  await email.fill("anna.petrova@example.org");
  await email.focus();
  expect(await sweep(page, 700)).toEqual([]);
  await expect(email).toHaveValue("anna.petrova@example.org");
  await expect(email).toBeFocused();
  await page.keyboard.press("Enter");
  const code = page.getByLabel("Код из шести цифр");
  await code.pressSequentially("123");
  expect(await sweep(page, 500)).toEqual([]);
  await expect(code).toHaveValue("123");
  await expect(code).toBeFocused();
});

test("подключение: выбранное устройство, приложение и раскрытые блоки остаются", async ({ page }) => {
  test.setTimeout(180_000);
  await page.setViewportSize({ width: 1280, height: 900 });
  await openScreen(page, byId("connect-manual"));
  await page.locator(".devices").getByRole("radio", { name: "Android" }).check();
  await page.locator(".apps").getByRole("radio", { name: "Happ" }).check();
  await page.locator("summary", { hasText: "Добавить вручную" }).click();
  expect(await sweep(page)).toEqual([]);
  await expect(page.locator(".devices").getByRole("radio", { name: "Android" })).toBeChecked();
  await expect(page.locator(".apps").getByRole("radio", { name: "Happ" })).toBeChecked();
  await expect(page.locator(".manual-body")).toBeVisible();
});

test("открытый диалог: помещается на любой ширине и не закрывается", async ({ page }) => {
  test.setTimeout(180_000);
  await openScreen(page, byId("link-email-code"));
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Код из шести цифр").pressSequentially("12");
  expect(await sweep(page, 480)).toEqual([]);
  await expect(dialog).toBeVisible();
  await expect(dialog.getByLabel("Код из шести цифр")).toHaveValue("12");
  for (const size of [
    { width: 320, height: 480 },
    { width: 844, height: 390 },
    { width: 1280, height: 420 },
  ]) {
    await page.setViewportSize(size);
    await settle(page);
    // Нижняя кнопка диалога достижима прокруткой внутри него.
    const last = dialog.getByRole("button").last();
    await last.scrollIntoViewIfNeeded();
    await expect(last).toBeInViewport();
    await dialog.getByRole("button", { name: "Закрыть" }).first().scrollIntoViewIfNeeded();
    await expect(dialog.getByRole("button", { name: "Закрыть" }).first()).toBeInViewport();
  }
});

test("меню телефона закрывается само, когда окно стало широким", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await openScreen(page, byId("home"));
  await page.getByRole("button", { name: "Меню" }).click();
  await expect(page.getByRole("dialog", { name: "Меню" })).toBeVisible();
  await page.setViewportSize({ width: 1280, height: 900 });
  await settle(page);
  // На широком окне разделы видны в шапке: меню не должно её загораживать.
  await expect(page.getByRole("dialog", { name: "Меню" })).toBeHidden();
  await expect(page.getByRole("navigation", { name: "Разделы" })).toBeVisible();
});

for (const [name, portrait] of Object.entries({
  телефон: { width: 390, height: 844 },
  планшет: { width: 820, height: 1180 },
})) {
  test(`поворот: ${name}`, async ({ page }) => {
    const landscape = { width: portrait.height, height: portrait.width };
    await page.setViewportSize(portrait);
    await openScreen(page, byId("login-code"));
    const code = page.getByLabel("Код из шести цифр");
    await code.pressSequentially("4821");
    for (const size of [landscape, portrait, landscape]) {
      await page.setViewportSize(size);
      await settle(page);
      expect(await sideways(page)).toBe(0);
      await expect(code).toHaveValue("4821");
      await expect(code).toBeFocused();
      await expect(code).toBeInViewport();
    }
  });
}

test("экранная клавиатура: поле с кодом и кнопка видны над ней", async ({ page }) => {
  // Клавиатура забирает примерно половину высоты телефона.
  await page.setViewportSize({ width: 390, height: 844 });
  await openScreen(page, byId("login-code"));
  await page.setViewportSize({ width: 390, height: 430 });
  const code = page.getByLabel("Код из шести цифр");
  await code.focus();
  await code.scrollIntoViewIfNeeded();
  await expect(code).toBeInViewport({ ratio: 1 });
  await page.getByRole("button", { name: "Войти", exact: true }).scrollIntoViewIfNeeded();
  await expect(page.getByRole("button", { name: "Войти", exact: true })).toBeInViewport({ ratio: 1 });
});

test("плотность пикселей не меняет раскладку", async ({ browser, baseURL }) => {
  test.setTimeout(180_000);
  for (const id of ["home", "login", "app-trial", "connect-ios", "settings"]) {
    let first: string | undefined;
    for (const deviceScaleFactor of [1, 1.5, 2, 3]) {
      const context = await browser.newContext({
        baseURL: baseURL ?? "",
        ignoreHTTPSErrors: true,
        locale: "ru-RU",
        timezoneId: "Europe/Moscow",
        viewport: { width: 390, height: 844 },
        deviceScaleFactor,
      });
      const page = await context.newPage();
      await openScreen(page, byId(id));
      await settle(page);
      const boxes = await page.evaluate(() =>
        [...document.querySelectorAll("h1,h2,h3,p,a,button,input,svg")]
          .filter((el) => el.checkVisibility())
          .map((el) => {
            const r = el.getBoundingClientRect();
            return [r.left, r.top, r.width, r.height].map((n) => Math.round(n)).join(",");
          })
          .join(";"),
      );
      await page.screenshot({ path: `e2e/__frames__/dpr-${id}-${deviceScaleFactor}.png` });
      first ??= boxes;
      expect(similar(first, boxes), `${id}, плотность ${deviceScaleFactor}`).toBe(true);
      await context.close();
    }
  }
});

/** Дробная плотность округляет края до физических пикселей: допускается 1 px. */
function similar(a: string, b: string): boolean {
  const [x, y] = [a, b].map((s) => s.split(/[;,]/).map(Number));
  return Boolean(x && y && x.length === y.length && x.every((n, i) => Math.abs(n - (y[i] ?? Number.NaN)) <= 1));
}
