/**
 * Меню кабинета: подсветка едет от раздела к разделу через все, что между ними.
 *
 * Положение подсветки читается из стилей, а не со снимка: во время раскрытия
 * страницы WebKit не отдаёт на снимок меню, хотя на экране рисует.
 */
import type { Page } from "@playwright/test";
import { expect, test } from "../stand.ts";
import { heightFor, openScreen, type Screen, screens, settle } from "./screens.ts";

const byId = (id: string): Screen => {
  const found = screens.find((s) => s.id === id);
  if (!found) throw new Error(id);
  return found;
};
const titles = ["Дом", "Подключение", "Тарифы", "Друзья", "Настройки"] as const;
type Title = (typeof titles)[number];

/** Кабинет, в котором открывается каждый раздел. */
const cabinet: Screen = {
  ...byId("app-active"),
  api: Object.assign(
    {},
    ...["connect-ios", "plans-active", "friends", "settings", "devices"].map((id) => byId(id).api),
  ),
};
const phone = { width: 390, height: 844 };
const desktop = { width: 1440, height: 900 };

const tab = (page: Page, title: string) =>
  page.getByRole("navigation", { name: "Кабинет" }).getByRole("link", { name: title, exact: true });

interface Spot {
  from: number;
  to: number;
  opacity: number;
}
/** Где сейчас подсветка: края выреза в координатах окна. */
const spot = (page: Page): Promise<Spot> =>
  page.evaluate(() => {
    const on = document.querySelector(".tabs-lit") as HTMLElement;
    const box = on.getBoundingClientRect();
    const { clipPath, opacity } = getComputedStyle(on);
    // inset(сверху справа снизу слева round …)
    const [, right = Number.NaN, , left = Number.NaN] = (clipPath.match(/-?[\d.]+(?=px)/g) ?? []).map(Number);
    return { from: box.left + left, to: box.right - right, opacity: Number(opacity) };
  });
const boxOf = async (page: Page, title: string) => {
  const box = await tab(page, title).boundingBox();
  if (!box) throw new Error(title);
  return { from: box.x, to: box.x + box.width };
};
async function expectOn(page: Page, title: string, note = title): Promise<void> {
  const [now, box] = [await spot(page), await boxOf(page, title)];
  expect(now.opacity, note).toBe(1);
  expect(Math.abs(now.from - box.from) + Math.abs(now.to - box.to), `${note}: подсветка стоит на разделе`).toBeLessThan(
    1,
  );
}

/** Останавливает всё движение сразу после нажатия; возвращает, сколько длится поездка. */
const freeze = (page: Page) =>
  page.evaluate(async () => {
    const ride = () => document.getAnimations().find((a) => a.id === "ride");
    const until = performance.now() + 1500;
    while (!ride() && performance.now() < until) await new Promise(requestAnimationFrame);
    for (const a of document.getAnimations()) if (a.timeline instanceof DocumentTimeline) a.pause();
    return Number(ride()?.effect?.getComputedTiming().endTime ?? 0);
  });
const seek = (page: Page, ms: number) =>
  page.evaluate((time) => {
    for (const a of document.getAnimations()) {
      const end = Number(a.effect?.getComputedTiming().endTime);
      if (a.timeline instanceof DocumentTimeline && Number.isFinite(end)) a.currentTime = Math.min(time, end - 0.01);
    }
  }, ms);
const resume = (page: Page) =>
  page.evaluate(() => {
    for (const a of document.getAnimations()) if (a.timeline instanceof DocumentTimeline) a.play();
  });

for (const [name, size] of [
  ["телефон", phone],
  ["компьютер", desktop],
] as const) {
  test(`${name}: подсветка проезжает все разделы на пути, быстро и без скачков`, async ({ page }) => {
    await page.setViewportSize(size);
    await openScreen(page, cabinet);
    await settle(page);
    const times = new Map<number, number>();
    const walk: Title[] = ["Настройки", "Дом", "Подключение", "Друзья", "Тарифы", "Дом"];
    let at: Title = "Дом";
    for (const to of walk) {
      const [start, goal] = [await boxOf(page, at), await boxOf(page, to)];
      const right = titles.indexOf(to) > titles.indexOf(at);
      await tab(page, to).click();
      const total = await freeze(page);
      const steps = Math.abs(titles.indexOf(to) - titles.indexOf(at));
      times.set(steps, Math.max(times.get(steps) ?? 0, total));
      expect(total, `${at} → ${to}: едет`).toBeGreaterThanOrEqual(240);
      expect(total, `${at} → ${to}: быстро`).toBeLessThanOrEqual(420);

      const way: Spot[] = [];
      for (let i = 0; i <= 40; i++) {
        await seek(page, (total * i) / 40);
        way.push(await spot(page));
      }
      const [first, last] = [way[0], way.at(-1)];
      if (!first || !last) throw new Error("нет кадров");
      expect(
        Math.abs(first.from - start.from) + Math.abs(first.to - start.to),
        `${at} → ${to}: с прежнего места`,
      ).toBeLessThan(2);
      expect(Math.abs(last.from - goal.from) + Math.abs(last.to - goal.to), `${at} → ${to}: до нового`).toBeLessThan(2);
      way.forEach((now, i) => {
        const before = way[i - 1];
        if (!before) return;
        const back = right
          ? Math.min(now.from - before.from, now.to - before.to)
          : Math.max(now.from - before.from, now.to - before.to);
        expect(right ? back >= -0.5 : back <= 0.5, `${at} → ${to}: назад не дёргается`).toBe(true);
        expect(now.to - now.from, `${at} → ${to}: не схлопывается`).toBeGreaterThan(20);
        expect(now.opacity, `${at} → ${to}: не мигает`).toBe(1);
      });
      for (const between of titles.slice(...[titles.indexOf(at), titles.indexOf(to)].sort((a, b) => a - b)).slice(1)) {
        const box = await boxOf(page, between);
        const middle = (box.from + box.to) / 2;
        expect(
          way.some((now) => now.from < middle && middle < now.to),
          `${at} → ${to}: проезжает через «${between}»`,
        ).toBe(true);
      }
      await resume(page);
      await settle(page);
      await expectOn(page, to);
      await expect(tab(page, to)).toHaveAttribute("aria-current", "page");
      at = to;
    }
    // Соседний раздел ближе — и едет быстрее, чем через всё меню.
    expect(times.get(1) ?? 0).toBeLessThan(times.get(4) ?? 0);
  });
}

test("одновременно подсвечен один раздел, и только под подсветкой надпись белая", async ({ page, browserName }) => {
  test.skip(browserName === "webkit", "WebKit не отдаёт меню на снимок во время раскрытия страницы");
  for (const size of [phone, desktop]) {
    await page.setViewportSize(size);
    await openScreen(page, cabinet);
    await settle(page);
    await tab(page, "Настройки").click();
    const total = await freeze(page);
    for (const part of [0, 0.1, 0.25, 0.4, 0.6, 0.8, 1]) {
      await seek(page, total * part);
      const nav = await page.locator(".tabs").boundingBox();
      if (!nav) throw new Error("нет меню");
      // Полоска под надписями: на ней нет текста, только подложка и подсветка.
      const shot = await page.screenshot({
        clip: { x: nav.x, y: nav.y + nav.height - 9, width: nav.width, height: 2 },
        scale: "css",
      });
      const runs = await page.evaluate(async (png) => {
        const bytes = Uint8Array.from(atob(png), (c) => c.charCodeAt(0));
        const image = await createImageBitmap(new Blob([bytes], { type: "image/png" }));
        const canvas = new OffscreenCanvas(image.width, 1);
        const pen = canvas.getContext("2d");
        if (!pen) throw new Error("canvas");
        pen.drawImage(image, 0, 0);
        const { data } = pen.getImageData(0, 0, image.width, 1);
        const found: [number, number][] = [];
        for (let x = 0; x < image.width; x++) {
          const violet = (data[x * 4] ?? 255) < 120 && (data[x * 4 + 2] ?? 0) > 180;
          const open = found.at(-1);
          if (!violet) continue;
          if (open && open[1] === x - 1) open[1] = x;
          else found.push([x, x]);
        }
        return found;
      }, shot.toString("base64"));
      expect(runs, `${size.width}px, ${part * 100} %: одна подсветка`).toHaveLength(1);
      const now = await spot(page);
      const [[a, b] = [0, 0]] = runs;
      // Углы скруглены, поэтому у края полоска короче самой подсветки.
      expect(nav.x + a).toBeGreaterThanOrEqual(now.from - 2);
      expect(nav.x + b).toBeLessThanOrEqual(now.to + 2);
    }
  }
});

test("второе нажатие на ходу: подсветка поворачивает с того места, где была", async ({ page }) => {
  for (const size of [phone, desktop]) {
    await page.setViewportSize(size);
    await openScreen(page, cabinet);
    await settle(page);
    await tab(page, "Настройки").click();
    const total = await freeze(page);
    await seek(page, total * 0.3);
    const before = await spot(page);
    const goal = await boxOf(page, "Подключение");
    expect(before.from, "ещё в пути").toBeGreaterThan(goal.from);
    await page.evaluate(() => document.querySelector<HTMLElement>('.tabs a[href="/app/connect"]')?.click());
    await expect(tab(page, "Подключение")).toHaveAttribute("aria-current", "page");
    await freeze(page);
    await seek(page, 0);
    const after = await spot(page);
    expect(Math.abs(after.from - before.from) + Math.abs(after.to - before.to), "без скачка").toBeLessThan(3);
    await resume(page);
    await settle(page);
    await expectOn(page, "Подключение");
  }
});

for (const [how, touch, size] of [
  ["пальцем", true, phone],
  ["мышью", false, desktop],
] as const) {
  test.describe(`нажатия ${how}`, () => {
    test.use({ hasTouch: touch });
    test(`быстро подряд ${how}: открыт и подсвечен последний раздел`, async ({ page }) => {
      await page.setViewportSize(size);
      await openScreen(page, cabinet);
      for (const pause of [0, 70, 200]) {
        for (const to of ["Настройки", "Тарифы", "Друзья", "Дом", "Подключение", "Настройки"]) {
          const box = await tab(page, to).boundingBox();
          if (!box) throw new Error(to);
          const [x, y] = [box.x + box.width / 2, box.y + box.height / 2];
          if (touch) await page.touchscreen.tap(x, y);
          else await page.mouse.click(x, y);
          await page.waitForTimeout(pause);
        }
        await expect(page, `пауза ${pause} мс`).toHaveURL(/\/app\/settings$/);
        await settle(page);
        await expectOn(page, "Настройки");
        await tab(page, "Дом").click();
        await settle(page);
      }
    });
  });
}

test("«Назад» и «Вперёд» возвращают подсветку", async ({ page }) => {
  await page.setViewportSize(phone);
  await openScreen(page, cabinet);
  await tab(page, "Друзья").click();
  await expect(page).toHaveURL(/\/app\/friends$/);
  await page.goBack();
  expect(await freeze(page), "едет и назад").toBeGreaterThan(0);
  await resume(page);
  await settle(page);
  await expectOn(page, "Дом");
  await page.goForward();
  await expect(page).toHaveURL(/\/app\/friends$/);
  await settle(page);
  await expectOn(page, "Друзья");
});

test("страница не из меню: подсветка гаснет, а потом едет с прежнего раздела", async ({ page }) => {
  await page.setViewportSize(desktop);
  await openScreen(page, cabinet);
  await page.getByRole("link", { name: "Управлять устройствами" }).click();
  await expect(page).toHaveURL(/\/app\/devices$/);
  await settle(page);
  expect((await spot(page)).opacity).toBe(0);
  await expect(page.locator(".tabs [aria-current]")).toHaveCount(0);
  const home = await boxOf(page, "Дом");
  await tab(page, "Тарифы").click();
  await freeze(page);
  await seek(page, 0);
  expect(Math.abs((await spot(page)).from - home.from)).toBeLessThan(2);
  await resume(page);
  await settle(page);
  await expectOn(page, "Тарифы");

  // Сразу открыли страницу не из меню: ехать неоткуда, подсветка просто появляется.
  await openScreen(page, { ...cabinet, path: "/app/devices" });
  await settle(page);
  expect((await spot(page)).opacity).toBe(0);
  await tab(page, "Настройки").click();
  await expect(page).toHaveURL(/\/app\/settings$/);
  await settle(page);
  await expectOn(page, "Настройки");
});

test("на любой ширине и при крупном тексте подсветка и её надписи совпадают с меню", async ({ page }) => {
  test.setTimeout(240_000);
  for (const text of [16, 21]) {
    await page.setViewportSize(phone);
    await openScreen(page, cabinet);
    await page.evaluate((px) => document.documentElement.style.setProperty("font-size", `${px}px`), text);
    for (const width of [320, 359, 360, 390, 430, 544, 767, 768, 820, 959, 960, 1024, 1366, 1920, 2560]) {
      await page.setViewportSize({ width, height: heightFor(width) });
      for (const title of ["Дом", "Подключение", "Настройки"]) {
        await page.evaluate((name) => {
          for (const a of document.querySelectorAll<HTMLElement>(".tabs a")) if (a.textContent === name) a.click();
        }, title);
        await expect(tab(page, title)).toHaveAttribute("aria-current", "page");
        await settle(page);
        await expectOn(page, title, `${title}, ${width}px, текст ${text}px`);
      }
      const apart = await page.evaluate(() => {
        const rects = (root: string) =>
          [...document.querySelectorAll(`${root}, ${root} > span, ${root} > .icon`)].map((el) =>
            el.getBoundingClientRect(),
          );
        const [real, copy] = [rects(".tabs > a"), rects(".tabs-lit > .tab")];
        if (real.length !== copy.length) return 1000;
        return Math.max(
          ...real.map((r, i) => {
            const c = copy[i] as DOMRect;
            return Math.max(
              Math.abs(r.x - c.x),
              Math.abs(r.y - c.y),
              Math.abs(r.width - c.width),
              Math.abs(r.height - c.height),
            );
          }),
        );
      });
      expect(apart, `${width}px, текст ${text}px: копия меню точно над меню`).toBeLessThan(0.1);
      // Окно меняется, а подсветка остаётся на разделе — без поездки.
      await page.setViewportSize({ width: width + 24, height: heightFor(width) });
      await expect(async () => expectOn(page, "Настройки", `после растягивания с ${width}px`)).toPass({
        timeout: 2000,
      });
      expect(await page.evaluate(() => document.getAnimations().some((a) => a.id === "ride")), "без поездки").toBe(
        false,
      );
    }
  }
});

test("клавиатура: рамка фокуса видна и на открытом разделе", async ({ page }) => {
  for (const size of [phone, desktop]) {
    await page.setViewportSize(size);
    await openScreen(page, cabinet);
    await settle(page);
    await page.keyboard.press("Tab");
    await tab(page, "Дом").focus();
    const ring = await tab(page, "Дом").evaluate((el) => {
      const s = getComputedStyle(el);
      return { style: s.outlineStyle, color: s.outlineColor, offset: s.outlineOffset, z: s.zIndex };
    });
    expect(ring.style).toBe("solid");
    // На телефоне рамка внутри фиолетовой подсветки, поэтому она белая и лежит выше неё.
    if (size === phone) expect(ring).toMatchObject({ color: "rgb(255, 255, 255)", z: "1" });
    else expect(Number.parseFloat(ring.offset)).toBeGreaterThan(0);
    await tab(page, "Друзья").focus();
    await page.keyboard.press("Enter");
    await expect(page).toHaveURL(/\/app\/friends$/);
    await settle(page);
    await expectOn(page, "Друзья");
  }
});

test.describe("prefers-reduced-motion", () => {
  test.use({ contextOptions: { reducedMotion: "reduce" } });
  test("подсветка сразу на новом месте", async ({ page }) => {
    await page.setViewportSize(phone);
    await openScreen(page, cabinet);
    for (const title of ["Настройки", "Дом", "Тарифы"]) {
      await tab(page, title).click();
      await expect(tab(page, title)).toHaveAttribute("aria-current", "page");
      expect(await page.evaluate(() => document.getAnimations().some((a) => a.id === "ride"))).toBe(false);
      await expectOn(page, title);
    }
  });
});

test("высокая контрастность: открытый раздел выделен системным цветом", async ({ page, browserName }) => {
  test.skip(browserName !== "chromium", "режим включается только в Chromium");
  await page.emulateMedia({ forcedColors: "active" });
  await page.setViewportSize(phone);
  await openScreen(page, cabinet);
  const [here, other] = await Promise.all(
    ["Дом", "Тарифы"].map((t) => tab(page, t).evaluate((el) => getComputedStyle(el).backgroundColor)),
  );
  expect(here).not.toBe(other);
  await expect(page.locator(".tabs-lit")).toBeHidden();
});
