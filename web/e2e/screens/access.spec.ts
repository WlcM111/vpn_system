/** Доступность каждого экрана: WCAG 2.2 AA (axe), крупный текст, масштаб 200 и 400 %. */
import AxeBuilder from "@axe-core/playwright";
import type { Page } from "@playwright/test";
import { expect, test } from "../stand.ts";
import { openScreen, screens, settle } from "./screens.ts";

const sizes = { phone: { width: 390, height: 844 }, desktop: { width: 1440, height: 900 } };

for (const [device, viewport] of Object.entries(sizes)) {
  test.describe(`axe ${device}`, () => {
    test.use({ viewport });
    for (const screen of screens) {
      if (screen.devices && !screen.devices.includes(device as "phone" | "desktop")) continue;
      test(screen.id, async ({ page }) => {
        await openScreen(page, screen);
        await settle(page);
        const { violations } = await new AxeBuilder({ page })
          .withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa", "best-practice"])
          .analyze();
        expect(
          violations.map((v) => `${v.id}: ${v.help} — ${v.nodes.map((n) => n.target.join(" ")).join("; ")}`),
        ).toEqual([]);
      });
    }
  });
}

const overflow = (page: Page) =>
  page.evaluate(() => {
    const clipped = [...document.querySelectorAll("h1,h2,h3,p,a,button,label,summary,li")].filter((el) => {
      const r = el.getBoundingClientRect();
      return r.width > 0 && !el.closest(".sr-only,.skip") && (r.right > window.innerWidth + 1 || r.left < -1);
    });
    return {
      scroll: document.documentElement.scrollWidth - document.documentElement.clientWidth,
      clipped: clipped.map((el) => `${el.tagName} «${el.textContent?.trim().slice(0, 40)}»`),
    };
  });

const checkWidth = async (page: Page) => {
  await settle(page);
  expect(await overflow(page)).toEqual({ scroll: 0, clipped: [] });
};

/**
 * Масштаб браузера уменьшает окно в CSS-пикселях: 1280×1024 при 200 % — это
 * 640×512, при 400 % — 320×256 (WCAG 1.4.10).
 */
for (const [zoom, viewport] of Object.entries({
  "200 %": { width: 640, height: 512 },
  "400 %": { width: 320, height: 256 },
})) {
  test.describe(`масштаб ${zoom}`, () => {
    test.use({ viewport });
    for (const screen of screens.filter((s) => !s.devices || s.devices.includes("phone"))) {
      test(screen.id, async ({ page }) => {
        await openScreen(page, screen);
        await checkWidth(page);
      });
    }
  });
}

/**
 * Крупный текст без изменения окна (WCAG 1.4.4): размер шрифта в настройках
 * браузера — 32 px вместо 16. От него зависят и rem в условиях @media, поэтому
 * страница перестраивается так же, как в настоящем браузере.
 */
test.describe("текст 200 %", () => {
  test.use({ viewport: { width: 1280, height: 900 } });
  for (const screen of screens.filter((s) => !s.devices || s.devices.includes("phone"))) {
    test(screen.id, async ({ page, context }) => {
      const cdp = await context.newCDPSession(page);
      await cdp.send("Page.setFontSizes", { fontSizes: { standard: 32, fixed: 26 } });
      await openScreen(page, screen);
      expect(await page.evaluate(() => Number.parseFloat(getComputedStyle(document.documentElement).fontSize))).toBe(
        32,
      );
      await checkWidth(page);
    });
  }
});

/**
 * Крупный системный текст на телефоне: встроенный браузер Telegram на Android
 * увеличивает им только буквы, отступы и ширина блоков не меняются.
 */
test.describe("системный текст 130 %", () => {
  test.use({ viewport: { width: 360, height: 780 } });
  for (const screen of screens.filter((s) => !s.devices || s.devices.includes("phone"))) {
    test(screen.id, async ({ page }) => {
      await openScreen(page, screen);
      await settle(page);
      await page.evaluate(() => {
        const all = [...document.querySelectorAll<HTMLElement>("body *")].filter((el) => el instanceof HTMLElement);
        // Сначала все размеры, потом замена: иначе вложенные выросли бы дважды.
        const sizes = all.map((el) => ({ el, px: Number.parseFloat(getComputedStyle(el).fontSize) }));
        for (const { el, px } of sizes) el.style.fontSize = `${px * 1.3}px`;
      });
      await checkWidth(page);
    });
  }
});
