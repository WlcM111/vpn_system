/**
 * Снимки каждого экрана и состояния: видимая область и страница целиком.
 * Сравнение с эталоном попиксельное, без допусков и масок.
 */
import { devices } from "@playwright/test";
import { expect, test } from "../stand.ts";
import { type Device, openScreen, screens, settle, steadyScroll } from "./screens.ts";

const { userAgent: iphone } = devices["iPhone 15"];
const { userAgent: ipad } = devices["iPad (gen 11)"];
const { userAgent: desktop } = devices["Desktop Chrome"];

const viewports: Record<Device, { viewport: { width: number; height: number }; userAgent: string }> = {
  phone: { viewport: { width: 390, height: 844 }, userAgent: iphone },
  tablet: { viewport: { width: 820, height: 1180 }, userAgent: ipad },
  desktop: { viewport: { width: 1440, height: 900 }, userAgent: desktop },
};

for (const [device, options] of Object.entries(viewports) as [Device, (typeof viewports)[Device]][]) {
  test.describe(device, () => {
    test.use(options);
    for (const screen of screens) {
      if (screen.devices && !screen.devices.includes(device)) continue;
      test(screen.id, async ({ page }) => {
        await openScreen(page, screen);
        await settle(page);
        await steadyScroll(page);
        const exact = { maxDiffPixels: 0, threshold: 0.05 };
        await expect(page).toHaveScreenshot([device, `${screen.id}.png`], exact);
        const long = await page.evaluate(() => document.documentElement.scrollHeight > window.innerHeight + 1);
        if (!long) return;
        // На время снимка целиком Chromium меняет размер окна и порой прокручивает
        // страницу к полю с фокусом. Само поле в фокусе есть на снимке выше.
        await page.evaluate(() => {
          if (document.activeElement instanceof HTMLElement) document.activeElement.blur();
          window.scrollTo({ top: 0, behavior: "instant" });
        });
        await expect(page).toHaveScreenshot([device, `${screen.id}-full.png`], { ...exact, fullPage: true });
      });
    }
  });
}
