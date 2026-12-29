/**
 * Снимки основных экранов на всех обязательных размерах, на границах
 * перестроения и в трёх движках. Полный набор состояний на телефоне, планшете и
 * компьютере снимает shots.spec.ts, геометрию остальных состояний на этих
 * размерах проверяет layout.spec.ts.
 */
import { expect, test } from "../stand.ts";
import { breakpoints, heightFor, low, openScreen, screens, settle, steadyScroll } from "./screens.ts";

const main = [
  "home",
  "login-code",
  "help",
  "app-trial",
  "connect-apps",
  "plans",
  "pay-awaiting",
  "history",
  "friends",
  "settings",
  "link-email-code",
];
/** Обязательные размеры, кроме снятых в shots.spec.ts, и малая высота окна. */
const sizes = [
  "320x780",
  "360x780",
  "430x932",
  "768x1024",
  "1024x768",
  "1280x800",
  "1366x768",
  "1920x1080",
  "2560x1440",
];
/** По обе стороны каждой точки перестроения. */
const edges = breakpoints.flatMap((w) => [`${w - 1}x${heightFor(w)}`, `${w}x${heightFor(w)}`]);

for (const size of new Set([...sizes, ...low.map((s) => `${s.width}x${s.height}`), ...edges])) {
  const [width = 0, height = 0] = size.split("x").map(Number);
  test.describe(size, () => {
    test.use({ viewport: { width, height } });
    for (const screen of screens.filter((s) => main.includes(s.id))) {
      test(screen.id, async ({ page, browserName, problems }) => {
        await openScreen(page, screen);
        await settle(page);
        await steadyScroll(page);
        const folder = browserName === "chromium" ? "sizes" : browserName;
        // Курсор в поле мигает, а стиль Playwright, который его прячет, в WebKit
        // не проходит через политику страницы — о чём WebKit и сообщает.
        await page.evaluate(() => {
          if (document.activeElement instanceof HTMLElement) document.activeElement.style.caretColor = "transparent";
        });
        const before = problems.length;
        await expect(page).toHaveScreenshot([folder, size, `${screen.id}.png`], { maxDiffPixels: 0, threshold: 0.05 });
        const own = problems.splice(before).filter((text) => !text.startsWith("Refused to apply a stylesheet"));
        problems.push(...own);
      });
    }
  });
}
