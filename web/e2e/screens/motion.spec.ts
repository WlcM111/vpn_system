/**
 * Движение: промежуточные кадры переходов, отсутствие сдвигов, нажатия и ввод
 * во время анимации, спокойный вариант при prefers-reduced-motion.
 *
 * Кадры получаются остановкой анимаций на заданной доле времени и ложатся в
 * e2e/__frames__ — их просматривают глазами.
 */
import type { Page } from "@playwright/test";
import { expect, test } from "../stand.ts";
import { access, signedIn } from "./fixtures.ts";
import { ignoreAppLinks, openScreen, type Screen, screens, settle } from "./screens.ts";

const byId = (id: string): Screen => {
  const found = screens.find((s) => s.id === id);
  if (!found) throw new Error(id);
  return found;
};
const phone = { width: 390, height: 844 };
const desktop = { width: 1440, height: 900 };

interface Move {
  id: string;
  screen: string | Screen;
  size: { width: number; height: number };
  /** Нажатие, которое запускает движение; без него — появление страницы. */
  press?: (page: Page) => Promise<void>;
  /** Что сдвигается намеренно: остальное обязано стоять на месте. */
  moving?: string;
}

const button = (name: string | RegExp) => (page: Page) => page.getByRole("button", { name }).first().click();
const link = (name: string) => (page: Page) => page.getByRole("link", { name, exact: true }).first().click();

/** Пробный период включается на глазах: до нажатия доступа нет, после — есть. */
const firstTrial: Screen = {
  ...byId("app-none"),
  api: {
    ...byId("app-none").api,
    "GET me": (_, call) => ({ body: signedIn(call === 1 ? access.none : access.trialNew) }),
  },
};

const moves: Move[] = [
  { id: "hero-phone", screen: "home", size: phone },
  { id: "hero-desktop", screen: "home", size: desktop },
  { id: "place-desktop", screen: "home", size: desktop, press: button("Гостиница"), moving: ".places" },
  { id: "place-phone", screen: "home", size: phone, press: button("Гостиница"), moving: ".places, .floor-places ~ *" },
  { id: "menu", screen: "home", size: phone, press: button("Меню") },
  { id: "page-login", screen: "home", size: phone, press: link("Войти") },
  { id: "page-login-desktop", screen: "home", size: desktop, press: link("Войти") },
  { id: "page-connect", screen: "app-trial", size: phone, press: link("Подключение") },
  { id: "page-plans-desktop", screen: "app-trial", size: desktop, press: link("Тарифы") },
  { id: "dialog-phone", screen: "settings-email", size: phone, press: button("Привязать Telegram"), moving: "dialog" },
  {
    id: "dialog-desktop",
    screen: "settings-email",
    size: desktop,
    press: button("Привязать Telegram"),
    moving: "dialog",
  },
  { id: "windows-light", screen: firstTrial, size: desktop, press: button("Включить 7 дней бесплатно") },
  {
    id: "error",
    screen: "login-email-failed",
    size: phone,
  },
];

/** Останавливает всё движение, когда оно началось; возвращает полную длительность. */
const freeze = (page: Page) =>
  page.evaluate(async () => {
    const finite = () =>
      document
        .getAnimations()
        .filter(
          (a) =>
            a.timeline instanceof DocumentTimeline && Number.isFinite(Number(a.effect?.getComputedTiming().endTime)),
        );
    const until = performance.now() + 1500;
    while (!finite().length && performance.now() < until) await new Promise(requestAnimationFrame);
    // Переход страницы сначала снимает старый экран: ждём его псевдоэлементы.
    await new Promise(requestAnimationFrame);
    for (const a of finite()) a.pause();
    return Math.max(0, ...finite().map((a) => Number(a.effect?.getComputedTiming().endTime)));
  });

const seek = (page: Page, ms: number) =>
  page.evaluate(async (time) => {
    for (const a of document.getAnimations()) {
      if (!(a.timeline instanceof DocumentTimeline)) continue;
      const end = Number(a.effect?.getComputedTiming().endTime);
      if (Number.isFinite(end)) a.currentTime = Math.min(time, end);
    }
    await new Promise(requestAnimationFrame);
    await new Promise(requestAnimationFrame);
  }, ms);

/** Где стоят заголовки, кнопки и поля: по ним виден сдвиг содержимого. */
const places = (page: Page, moving: string) =>
  page.evaluate((selector) => {
    const root = document.querySelector("dialog[open]") ?? document.body;
    return [...root.querySelectorAll("h1,h2,h3,button,a.button,input,.lead")]
      .filter((el) => el.checkVisibility() && !(selector && el.closest(selector)))
      .map((el) => {
        const r = el.getBoundingClientRect();
        return `${el.tagName} ${(el.textContent ?? "").slice(0, 24)} ${Math.round(r.left)},${Math.round(r.top)}`;
      });
  }, moving);

for (const move of moves) {
  test(`кадры: ${move.id}`, async ({ page }) => {
    await page.setViewportSize(move.size);
    await openScreen(page, typeof move.screen === "string" ? byId(move.screen) : move.screen);
    if (move.press) {
      await settle(page);
      await move.press(page);
    }
    const total = await freeze(page);
    expect(total, "движение есть").toBeGreaterThan(0);
    expect(total, "движение короткое").toBeLessThanOrEqual(1600);
    const seen: string[][] = [];
    for (const part of [0, 0.25, 0.5, 0.75, 1]) {
      await seek(page, total * part);
      await page.screenshot({ path: `e2e/__frames__/${move.id}-${part * 100}.png` });
      seen.push(await places(page, move.moving ?? ""));
      expect(
        await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth),
        "прокрутка вбок во время движения",
      ).toBe(0);
    }
    for (const frame of seen) expect(frame, "содержимое не сдвигается").toEqual(seen.at(-1));
  });
}

test("ввод и нажатия во время переходов не теряются", async ({ page }) => {
  await page.setViewportSize(phone);
  await openScreen(page, byId("home"));
  // Второе нажатие до конца перехода открывает второй экран, а не пропадает.
  await page.evaluate(() => {
    document.querySelector<HTMLElement>(".top a.button")?.click();
    setTimeout(() => document.querySelector<HTMLElement>('.bottom a[href="/help"]')?.click(), 60);
  });
  await expect(page).toHaveURL(/\/help$/);
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Помощь");
  await page.evaluate(() => document.querySelector<HTMLElement>(".top a.button")?.click());
  await page.getByLabel("Почта", { exact: true }).pressSequentially("anna@example.org", { delay: 5 });
  await expect(page.getByLabel("Почта", { exact: true })).toHaveValue("anna@example.org");
});

// Настоящее нажатие, а не el.click(): пока экран раскрывается, браузер отдаёт
// его всей странице, и без помощи сайта оно пропало бы.
for (const [how, touch] of [
  ["мышью", false],
  ["пальцем", true],
] as const) {
  test.describe(`нажатие ${how} во время раскрытия`, () => {
    test.use({ hasTouch: touch });
    test("доходит до кнопки под указателем", async ({ page }) => {
      await page.setViewportSize(phone);
      await openScreen(page, byId("login"));
      const side = await page.locator(".switch-side").nth(1).boundingBox();
      if (!side) throw new Error("нет переключателя");
      const [x, y] = [side.x + side.width / 2, side.y + side.height / 2];
      const lost: number[] = [];
      for (const wait of [0, 60, 120, 200, 300, 450]) {
        await openScreen(page, byId("home"));
        await settle(page);
        await page.locator(".top a.button").click();
        await page.locator(".switch-side").first().waitFor({ state: "attached" });
        await page.waitForTimeout(wait);
        if (touch) await page.touchscreen.tap(x, y);
        else await page.mouse.click(x, y);
        const chosen = page.getByRole("radio", { name: "Через Telegram" });
        await expect(chosen)
          .toBeChecked({ timeout: 2000 })
          .catch(() => lost.push(wait));
      }
      expect(lost, "потеряны нажатия через столько миллисекунд").toEqual([]);
    });
  });
}

test.describe("prefers-reduced-motion", () => {
  test.use({ contextOptions: { reducedMotion: "reduce" } });
  test("ни один экран не движется, переходы мгновенные", async ({ page }) => {
    test.setTimeout(240_000);
    const moving: Record<string, string[]> = {};
    for (const screen of screens) {
      if (screen.devices) continue;
      await openScreen(page, screen);
      const names = await page.evaluate(() =>
        document
          .getAnimations()
          .filter((a) => Number(a.effect?.getComputedTiming().duration) > 0)
          .map((a) => (a instanceof CSSAnimation ? a.animationName : a instanceof CSSTransition ? "" : a.id))
          .filter(Boolean),
      );
      if (names.length) moving[screen.id] = names;
    }
    expect(moving).toEqual({});
    await openScreen(page, byId("home"));
    const used = await page.evaluate(async () => {
      let calls = 0;
      const real = document.startViewTransition?.bind(document);
      if (real)
        document.startViewTransition = ((...args: Parameters<typeof real>) => {
          calls++;
          return real(...args);
        }) as typeof document.startViewTransition;
      document.querySelector<HTMLElement>(".top a.button")?.click();
      await new Promise((r) => setTimeout(r, 300));
      return calls;
    });
    expect(used, "переход без раскрытия").toBe(0);
    await expect(page.getByRole("heading", { level: 1 })).toHaveText("Вход");
  });
});

test("нажатие на раскрытое окно и повтор во время раскрытия", async ({ page }) => {
  await ignoreAppLinks(page);
  await page.setViewportSize(desktop);
  await openScreen(page, byId("home"));
  const names = ["Гостиница", "Аэропорт", "Дома", "Кафе", "Аэропорт"];
  for (const name of names) await page.getByRole("button", { name, exact: true }).click();
  await settle(page);
  const open = page.locator(".places li[data-open]");
  await expect(open).toHaveCount(1);
  await expect(open.getByRole("button")).toHaveText("Аэропорт");
});
