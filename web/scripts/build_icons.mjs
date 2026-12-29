// Растровые копии логотипа: значок для экрана телефона и картинка для писем
// (почтовые программы не показывают SVG). Запускать после изменения знака:
//
//   node scripts/build_icons.mjs      # из каталога web, нужен Chromium из Playwright
//
// Рисунок тот же, что у Mark (src/art/house.tsx). В значке вкладки дуг две, а не
// три, и линии толще: в 16 пикселях три сливаются.
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "@playwright/test";

const site = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "public");

const HOUSE =
  "M4.6 23.4 24 7.6 43.4 23.4M9.2 20.4V37a4 4 0 0 0 4 4h21.6a4 4 0 0 0 4-4V20.4M31.4 13.2V9.2a1.5 1.5 0 0 1 1.5-1.5h2.6A1.5 1.5 0 0 1 37 9.2v8.4";
const ARCS = [
  "M20.3 30.8A5 5 0 0 1 27.7 30.8M17 27.7A9.6 9.6 0 0 1 31 27.7M13.6 24.5A14.2 14.2 0 0 1 34.4 24.5",
  "M19.3 29.8A6.4 6.4 0 0 1 28.7 29.8M15.2 26A12 12 0 0 1 32.8 26",
];

const mark = ({ from, to, house, wifi, dot, arcs }) =>
  `<linearGradient id="m" x1="5" y1="34" x2="43" y2="14" gradientUnits="userSpaceOnUse"><stop stop-color="${from}"/><stop offset="1" stop-color="${to}"/></linearGradient>` +
  `<g fill="none" stroke="url(#m)" stroke-linecap="round" stroke-linejoin="round"><path stroke-width="${house}" d="${HOUSE}"/><path stroke-width="${wifi}" d="${arcs}"/></g>` +
  `<circle cx="24" cy="34.2" r="${dot}" fill="url(#m)"/>`;
const night = { from: "#a58bff", to: "#ff86c3" };
const svg = (body) => `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 48 48">${body}</svg>\n`;

const small = { ...night, house: 3.8, wifi: 3.6, dot: 2.7, arcs: ARCS[1] };
const tile = (radius, scale, look) =>
  svg(
    `<rect width="48" height="48" rx="${radius}" fill="#211247"/><g transform="translate(${24 - 24 * scale} ${24 - 24.3 * scale}) scale(${scale})">${mark(look)}</g>`,
  );
const letter = svg(mark({ from: "#5a32d4", to: "#d0368f", house: 3.2, wifi: 2.7, dot: 2.1, arcs: ARCS[0] }));

await writeFile(path.join(site, "icon.svg"), tile(11, 0.9, small));

const browser = await chromium.launch();
const png = async (name, size, source) => {
  const page = await browser.newPage({ viewport: { width: size, height: size } });
  await page.setContent(`<style>*{margin:0}svg{display:block;width:${size}px;height:${size}px}</style>${source}`);
  await page.screenshot({ path: path.join(site, name), omitBackground: true });
  await page.close();
};
// Углы значка скругляет сам телефон.
await png("icon-180.png", 180, tile(0, 0.74, { ...night, house: 3.2, wifi: 2.7, dot: 2.1, arcs: ARCS[0] }));
// В письме логотип занимает 40 пикселей; втрое больше — для чётких экранов.
await png("logo-mail.png", 120, letter);
await browser.close();
