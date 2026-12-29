/** Клавиатура: порядок обхода, видимый фокус, диалоги, меню, переходы. */
import type { Page } from "@playwright/test";
import { expect, test } from "../stand.ts";
import { openScreen, type Screen, screens, settle } from "./screens.ts";

const byId = (id: string): Screen => {
  const found = screens.find((s) => s.id === id);
  if (!found) throw new Error(id);
  return found;
};

/** WebKit на Mac обходит ссылки только с Option, в сборке для Linux — как обычно. */
const focused = (page: Page) =>
  page.evaluate(() => {
    const el = document.activeElement;
    if (!el || el === document.body) return null;
    const r = el.getBoundingClientRect();
    const mark = el instanceof HTMLInputElement && el.type === "radio" ? (el.nextElementSibling ?? el) : el;
    const box = el.closest(".field-box") ?? (el.matches(".toggle input") ? el.nextElementSibling : null) ?? mark;
    const s = getComputedStyle(box ?? el);
    const after = getComputedStyle(el, "::after");
    return {
      name: (el.getAttribute("aria-label") ?? el.textContent ?? (el as HTMLInputElement).name ?? "")
        .trim()
        .slice(0, 50),
      tag: el.tagName,
      ring: (s.outlineStyle !== "none" && Number.parseFloat(s.outlineWidth) >= 2) || after.outlineStyle === "solid",
      visible: r.bottom > 0 && r.top < window.innerHeight && r.width > 0,
      y: r.top + window.scrollY,
    };
  });

/** Обход начинается с начала страницы, даже если фокус уже стоял в поле. */
const fromStart = (page: Page) =>
  page.evaluate(() => {
    document.body.tabIndex = -1;
    document.body.focus();
    document.body.removeAttribute("tabindex");
  });

for (const id of [
  "home",
  "login",
  "login-code",
  "help",
  "app-trial",
  "connect-manual",
  "plans",
  "history",
  "settings",
  "pay-awaiting",
]) {
  test(`обход Tab: ${id}`, async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 900 });
    await openScreen(page, byId(id));
    await settle(page);
    await fromStart(page);
    const seen: string[] = [];
    const wrong: string[] = [];
    const total = await page.evaluate(
      () =>
        [...document.querySelectorAll<HTMLElement>("a[href],button,input,summary")].filter(
          (el) => el.checkVisibility() && !(el as HTMLButtonElement).disabled,
        ).length,
    );
    for (let i = 0; i < total + 3; i++) {
      await page.keyboard.press("Tab");
      const now = await focused(page);
      if (!now) break;
      const key = `${now.tag} ${now.name} ${Math.round(now.y)}`;
      if (seen.includes(key)) break;
      seen.push(key);
      if (!now.ring) wrong.push(`нет рамки фокуса: ${now.name}`);
      if (!now.visible) wrong.push(`фокус за экраном: ${now.name}`);
    }
    expect(wrong).toEqual([]);
    // Радиокнопки одной группы — одна остановка, поэтому остановок меньше.
    const radios = await page.locator("input[type=radio]").count();
    expect(seen.length).toBeGreaterThanOrEqual(total - radios - 1);
  });
}

test("ссылка «К содержанию» переносит к тексту страницы", async ({ page }) => {
  await openScreen(page, byId("help"));
  await page.keyboard.press("Tab");
  await expect(page.getByRole("link", { name: "К содержанию" })).toBeFocused();
  await page.keyboard.press("Enter");
  await page.keyboard.press("Tab");
  expect((await focused(page))?.name).toBe("Открыть подключение");
});

test("диалог удерживает фокус, закрывается Esc и возвращает фокус на кнопку", async ({ page }) => {
  await openScreen(page, byId("settings-email"));
  const open = page.getByRole("button", { name: "Привязать Telegram" });
  await open.focus();
  await page.keyboard.press("Enter");
  const dialog = page.getByRole("dialog");
  await expect(dialog).toBeVisible();
  for (let i = 0; i < 12; i++) {
    await page.keyboard.press("Tab");
    const inside = await page.evaluate(() => {
      const el = document.activeElement;
      return !el || el === document.body || Boolean(el.closest("dialog"));
    });
    expect(inside, "фокус не уходит под диалог").toBe(true);
  }
  await page.keyboard.press("Escape");
  await expect(dialog).toBeHidden();
  await expect(open).toBeFocused();
});

test("меню телефона: Esc закрывает и возвращает фокус", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await openScreen(page, byId("home"));
  const button = page.getByRole("button", { name: "Меню" });
  await button.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog", { name: "Меню" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog", { name: "Меню" })).toBeHidden();
  await expect(button).toBeFocused();
});

test("после перехода фокус на заголовке нового экрана", async ({ page }) => {
  await openScreen(page, byId("app-trial"));
  await page.getByRole("link", { name: "Тарифы", exact: true }).focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Тарифы");
  await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
  await expect(page).toHaveTitle(/^Тарифы/);
});

test("выбор стрелками: устройство и приложение меняются без мыши", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await openScreen(page, byId("ticket"));
  await page.getByRole("button", { name: "Другое устройство" }).focus();
  await page.keyboard.press("Enter");
  await expect(page.locator(".devices input:checked")).toBeFocused();
  const app = (name: string) => page.locator(".apps").getByRole("radio", { name, exact: true });
  await page.keyboard.press("ArrowRight");
  await expect(app("INCY"), "рекомендованное для Android").toBeChecked();
  await page.keyboard.press("ArrowRight");
  await expect(app("Happ"), "рекомендованное для Windows").toBeChecked();
  await app("Happ").focus();
  await page.keyboard.press("ArrowRight");
  await expect(app("INCY")).toBeChecked();
  await expect(app("INCY")).toBeFocused();
});
