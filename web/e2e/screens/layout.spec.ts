/**
 * Геометрия каждого экрана на всех размерах: содержимое не выходит за окно,
 * текст не обрезан, на каждый интерактивный элемент можно нажать, и они не
 * перекрывают друг друга. Размер меняется без перезагрузки.
 */
import type { Page } from "@playwright/test";
import { expect, test } from "../stand.ts";
import { breakpoints, heightFor, low, openScreen, screens, settle } from "./screens.ts";

/** Обязательные размеры, точки перестроения и соседние значения. */
const widths = [
  ...new Set([
    320,
    360,
    390,
    430,
    768,
    1024,
    1280,
    1366,
    1440,
    1920,
    2560,
    ...breakpoints.flatMap((b) => [b - 1, b, b + 1]),
  ]),
].sort((a, b) => a - b);

/** Выполняется в странице: возвращает описания найденных дефектов. */
function inspect(): string[] {
  const found: string[] = [];
  const root = document.documentElement;
  const vw = root.clientWidth;
  if (root.scrollWidth > vw) found.push(`горизонтальная прокрутка: ${root.scrollWidth} > ${vw}`);
  const scope = document.querySelector("dialog[open]") ?? document.body;
  const name = (el: Element) =>
    `${el.tagName.toLowerCase()}.${el.getAttribute("class") ?? ""} «${(el.getAttribute("aria-label") ?? el.textContent ?? "").trim().slice(0, 40)}»`;
  const shown = (el: Element) => {
    const r = el.getBoundingClientRect();
    return r.width > 0 && r.height > 0 && el.checkVisibility({ visibilityProperty: true });
  };

  // Текст не шире своего блока.
  for (const el of scope.querySelectorAll("h1,h2,h3,p,li,a,button,span,b,code,dt,dd,summary,label,small,legend")) {
    if (!shown(el) || el.closest(".sr-only,.skip,[aria-hidden=true]")) continue;
    const r = el.getBoundingClientRect();
    if (r.left < -1 || r.right > vw + 1)
      found.push(`за краем окна: ${name(el)} ${Math.round(r.left)}…${Math.round(r.right)}`);
    const box = el.closest("li,section,button,a,.notice,.dialog-body,.page,.floor,.tabs,.top");
    if (box && box !== el && !box.closest(".skip")) {
      const b = box.getBoundingClientRect();
      if (
        r.width > 0 &&
        (r.right > b.right + 1.5 || r.left < b.left - 1.5) &&
        getComputedStyle(el).position !== "absolute"
      )
        found.push(`шире блока: ${name(el)} в ${box.tagName.toLowerCase()}.${box.className}`);
    }
  }

  // Заголовок главной стоит в три строки: перенос внутри строки накрыл бы соседнюю.
  for (const part of scope.querySelectorAll(".hero h1 span")) {
    const range = document.createRange();
    range.selectNodeContents(part);
    if (new Set([...range.getClientRects()].map((r) => Math.round(r.top))).size > 1)
      found.push(`строка заголовка перенеслась: «${part.textContent}»`);
  }
  // Луна не касается текста.
  const moon = scope.querySelector(".moon path")?.getBoundingClientRect();
  for (const text of moon ? scope.querySelectorAll(".hero h1 span,.hero-text > p") : []) {
    const range = document.createRange();
    range.selectNodeContents(text);
    for (const r of range.getClientRects()) {
      const over =
        moon && r.right > moon.left && r.left < moon.right && r.bottom > moon.top + 2 && r.top < moon.bottom - 2;
      if (over) found.push(`луна задевает текст: «${text.textContent?.slice(0, 30)}»`);
    }
  }

  // Дверь внизу главной не заходит на текст и кнопки.
  const door = scope.querySelector(".porch")?.getBoundingClientRect();
  for (const el of door ? scope.querySelectorAll(".finale h2,.finale p,.finale a") : []) {
    const r = el.getBoundingClientRect();
    if (door && r.right > door.left && r.left < door.right && r.bottom > door.top && r.top < door.bottom)
      found.push(`дверь задевает: ${name(el)}`);
  }
  // Разделы в шапке широкого окна стоят посередине на каждой странице; сдвиг
  // возможен, только если до логотипа или кнопки остался один отступ.
  const nav = vw >= 960 ? scope.querySelector(".top nav") : null;
  if (nav) {
    const r = nav.getBoundingClientRect();
    const left = r.left - (nav.previousElementSibling?.getBoundingClientRect().right ?? 0);
    const right = (nav.nextElementSibling?.getBoundingClientRect().left || vw) - r.right;
    const gap = Number.parseFloat(getComputedStyle(nav.parentElement ?? nav).columnGap);
    if (Math.abs(r.left + r.right - vw) > 2 && Math.min(left, right) > gap + 1)
      found.push(`разделы сдвинуты от середины на ${Math.round((r.left + r.right - vw) / 2)}`);
  }

  // Слова в заголовках и на кнопках не рвутся посередине.
  for (const el of scope.querySelectorAll("h1,h2,h3,button,a.button,summary")) {
    if (!shown(el) || el.closest(".sr-only,.skip,[aria-hidden=true]")) continue;
    const texts = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
    for (let node = texts.nextNode(); node; node = texts.nextNode()) {
      for (const word of (node.textContent ?? "").matchAll(/[^\s\u00a0‑/-]+/g)) {
        const range = document.createRange();
        range.setStart(node, word.index);
        range.setEnd(node, word.index + word[0].length);
        if (new Set([...range.getClientRects()].map((r) => Math.round(r.top))).size > 1)
          found.push(`слово разорвано: «${word[0]}» в ${name(el)}`);
      }
    }
  }

  // Интерактивные элементы: размер, доступность нажатию, перекрытия.
  const controls = [...scope.querySelectorAll<HTMLElement>("a[href],button,input,summary")].filter(
    (el) => shown(el) && !el.closest(".skip"),
  );
  const inline = (el: Element) => getComputedStyle(el).display === "inline";
  // Сначала все места при одной прокрутке, потом нажатия: они прокручивают.
  const rects = controls.filter((el) => !inline(el)).map((el) => ({ el, r: el.getBoundingClientRect() }));
  for (const { el, r } of rects) {
    if (r.width < 24 || r.height < 24)
      found.push(`мельче 24×24: ${name(el)} ${Math.round(r.width)}×${Math.round(r.height)}`);
  }
  const y = window.scrollY;
  for (const el of controls) {
    el.scrollIntoView({ block: "center" });
    const r = inline(el) ? el.getClientRects()[0] : el.getBoundingClientRect();
    if (!r) continue;
    const hit = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
    const own = hit && (el.contains(hit) || hit.closest("label")?.contains(el));
    if (!own) found.push(`не нажимается: ${name(el)}, сверху ${hit ? name(hit) : "ничего"}`);
  }
  window.scrollTo(0, y);
  const fixed = (el: Element) => Boolean(el.closest(".tabs,.top"));
  rects.forEach((a, i) => {
    for (const b of rects.slice(i + 1)) {
      if (a.el.contains(b.el) || b.el.contains(a.el) || fixed(a.el) !== fixed(b.el)) continue;
      const w = Math.min(a.r.right, b.r.right) - Math.max(a.r.left, b.r.left);
      const h = Math.min(a.r.bottom, b.r.bottom) - Math.max(a.r.top, b.r.top);
      if (w > 1 && h > 1 && !(a.el.closest(".places") && b.el.closest(".places")))
        found.push(`перекрываются: ${name(a.el)} и ${name(b.el)} на ${Math.round(w)}×${Math.round(h)}`);
    }
  });
  return found;
}

async function check(
  page: Page,
  size: { width: number; height: number },
  report: Map<string, string[]>,
): Promise<void> {
  await page.setViewportSize(size);
  await settle(page);
  for (const problem of await page.evaluate(inspect)) {
    report.set(problem, [...(report.get(problem) ?? []), `${size.width}×${size.height}`]);
  }
}

for (const screen of screens) {
  const phoneOnly = screen.devices && !screen.devices.includes("desktop");
  test(`${screen.id}`, async ({ page }) => {
    const report = new Map<string, string[]>();
    await page.setViewportSize({ width: 390, height: 844 });
    await openScreen(page, screen);
    for (const width of widths.filter((w) => !phoneOnly || w < 960))
      await check(page, { width, height: heightFor(width) }, report);
    for (const size of low.filter((s) => !phoneOnly || s.width < 960)) await check(page, size, report);
    expect(Object.fromEntries(report), "дефекты раскладки").toEqual({});
  });
}

/** Что должно быть видно сразу, без прокрутки. */
const actions = {
  home: ".hero .button-main",
  "home-member": ".hero .button-main",
  login: ".login-form .button-main",
  "login-code": ".login-form .button-main",
  "login-telegram": ".login-form .button-main",
  "app-none": ".cabinet-main .button-main",
  "app-trial": ".cabinet-main .button-main",
  "app-expired": ".cabinet-main .button-main",
  "connect-windows": ".connect-go .button-main",
  plans: ".plan .button",
  "pay-awaiting": ".page .button-main",
};
for (const [id, selector] of Object.entries(actions)) {
  test(`главное действие видно сразу: ${id}`, async ({ page }) => {
    const screen = screens.find((s) => s.id === id);
    if (!screen) throw new Error(id);
    await openScreen(page, screen);
    const hidden: string[] = [];
    // Окна браузера на ноутбуках 1366×768, 1280×800, 1536×864 и 1440×900, телефоны и планшеты.
    for (const size of ["1366x657", "1280x720", "1536x730", "1440x789", "390x664", "360x667", "768x954", "1024x700"]) {
      const [width = 0, height = 0] = size.split("x").map(Number);
      await page.setViewportSize({ width, height });
      await settle(page);
      const bottom = await page
        .locator(selector)
        .first()
        .evaluate((el) => el.getBoundingClientRect().bottom + window.scrollY);
      if (bottom > height) hidden.push(`${size}: ниже края на ${Math.round(bottom - height)}`);
    }
    expect(hidden).toEqual([]);
  });
}
