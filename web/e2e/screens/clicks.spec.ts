/**
 * Нажатие на каждую кнопку, ссылку, переключатель и раскрывающийся блок
 * каждого экрана. У любого нажатия есть видимый результат: переход, запрос,
 * изменение страницы или фокуса. Внешние ссылки не открываются, но адрес
 * каждой сверяется со списком проверенных.
 */
import type { Page } from "@playwright/test";
import catalog from "../../src/catalog.json" with { type: "json" };
import { expect, test } from "../stand.ts";
import { openScreen, type Screen, screens, settle } from "./screens.ts";

const viewports = { phone: { width: 390, height: 844 }, desktop: { width: 1440, height: 900 } };

/** Всё, куда сайт может увести: магазины и сайты приложений, бот, поддержка, Apple. */
const install = Object.values(catalog.offers).flatMap((offers) => offers.flatMap((o) => o.install_url ?? []));
const outside = [
  ...install.map((url) => url.toLowerCase()),
  /^https:\/\/t\.me\/(house_e2e_bot|house_support)(\?start=[\w-]+)?$/,
  /^mailto:support@example\.com(\?|$)/,
  /^https:\/\/(support|apps|account)\.apple\.com\//,
  // Страница провайдера из данных экрана «Ждём оплаты».
  "https://pay.example.com/primer",
  /^(v2rage:\/\/import\?url=|happ:\/\/add\/|incy:\/\/add\/|v2raytun:\/\/import\/)https?/,
];
const known = (href: string) =>
  outside.some((rule) => (typeof rule === "string" ? rule === href.toLowerCase() : rule.test(href)));

const controls = "a[href],button,input,summary";

/** Состояние страницы, по которому виден результат нажатия. */
const picture = (page: Page) =>
  page.evaluate((selector) => {
    const flags = [...document.querySelectorAll("input,details,dialog,[aria-expanded],[aria-pressed]")].map((el) =>
      el instanceof HTMLInputElement
        ? `${el.checked}${el.value}`
        : `${el.hasAttribute("open")}${el.getAttribute("aria-expanded")}${el.getAttribute("aria-pressed")}`,
    );
    const focus = document.activeElement;
    return [
      location.href,
      document.body.textContent,
      flags.join(),
      focus?.id || focus?.tagName,
      Math.round(window.scrollY),
      document.querySelectorAll("[data-busy]").length,
      [...document.querySelectorAll(selector)].filter((el) => el.checkVisibility()).length,
    ].join("|");
  }, controls);

interface Control {
  index: number;
  tag: string;
  type: string;
  name: string;
  href: string;
  off: boolean;
  frame: boolean;
}

const list = (page: Page): Promise<Control[]> =>
  page.evaluate((selector) => {
    const modal = document.querySelector("dialog[open]");
    return [...document.querySelectorAll<HTMLElement>(selector)].flatMap((el, index) => {
      const shown = el.checkVisibility({ visibilityProperty: true }) && el.getBoundingClientRect().width > 0;
      if (!shown || el.closest(".skip") || (modal && !modal.contains(el))) return [];
      return [
        {
          index,
          tag: el.tagName,
          type: el instanceof HTMLInputElement ? el.type : "",
          name: (el.getAttribute("aria-label") ?? el.closest("label")?.textContent ?? el.textContent ?? "").trim(),
          href: el instanceof HTMLAnchorElement ? el.href : "",
          off: (el as HTMLButtonElement).disabled === true || el.getAttribute("aria-disabled") === "true",
          frame: Boolean(el.closest(".top,.bottom,.menu")),
        },
      ];
    });
  }, controls);

/** Шапка и подвал одинаковы на всех экранах раздела: их ссылки достаточно нажать один раз. */
const pressed = new Set<string>();

async function press(page: Page, screen: Screen, control: Control, origin: string): Promise<string | null> {
  const where = `«${control.name}»`;
  const target = page.locator(controls).nth(control.index);
  // /go/bot — переадресация в Telegram: её адрес проверяют сценарии.
  if (control.href === `${origin}/go/bot`) return null;
  if (control.tag === "A" && !control.href.startsWith(origin)) {
    if (!known(control.href)) return `${where}: неизвестный внешний адрес ${control.href}`;
    const [rel, blank] = [await target.getAttribute("rel"), await target.getAttribute("target")];
    if (blank === "_blank" && !rel?.includes("noopener")) return `${where}: нет rel=noopener`;
    // Схемы приложений и адреса чатов нажимаются в сценариях, здесь важен адрес.
    return null;
  }
  if (control.off) {
    // Выключенный элемент обязан объяснять себя: отсчёт, идущее действие,
    // уже раскрытое окно или пояснение, связанное с ним.
    const explained = await target.evaluate(
      (el) =>
        el.hasAttribute("data-busy") ||
        el.getAttribute("aria-expanded") === "true" ||
        Boolean(document.getElementById(el.getAttribute("aria-describedby") ?? "none")?.textContent),
    );
    return explained || /через \d|\d+:\d\d/.test(control.name) ? null : `${where}: выключена без объяснения`;
  }
  if (control.type === "email" || control.type === "text" || (control.tag === "INPUT" && control.type === "")) {
    await target.click();
    return (await target.evaluate((el) => el === document.activeElement)) ? null : `${where}: поле не получает фокус`;
  }
  const before = await picture(page);
  let requests = 0;
  const count = (r: { url: () => string }) => {
    if (r.url().includes("/api/")) requests++;
  };
  page.on("request", count);
  const already = control.type === "radio" && (await target.isChecked());
  if (control.tag === "INPUT") await target.click({ force: true });
  else await target.click();
  const samePlace = control.href && new URL(control.href).pathname === new URL(page.url()).pathname;
  let changed = already;
  for (let i = 0; i < 20 && !changed; i++) {
    changed = requests > 0 || (await picture(page)) !== before;
    if (!changed) await page.waitForTimeout(50);
  }
  page.off("request", count);
  if (!changed && !samePlace) return `${where}: ничего не происходит`;
  if (control.href) {
    const to = new URL(control.href);
    await expect(page).toHaveURL((url) => url.pathname === to.pathname || url.pathname === "/login");
    await expect(page.locator("h1").first()).toBeAttached();
    const lost = await page.getByRole("heading", { name: "Такой страницы нет" }).count();
    if (lost && screen.id !== "not-found") return `${where}: ведёт на несуществующую страницу ${to.pathname}`;
    if (to.hash) {
      // Раздел стоит под шапкой, а не просто попал в окно.
      const top = () =>
        page.locator(to.hash).evaluate((el) => {
          const { top: y } = el.getBoundingClientRect();
          const end = window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1;
          return y > -1 && (y < window.innerHeight / 3 || end);
        });
      const arrived = await expect
        .poll(top, { timeout: 3000 })
        .toBe(true)
        .then(() => true)
        .catch(() => false);
      if (!arrived) return `${where}: раздел ${to.hash} не открылся`;
    }
  }
  return null;
}

for (const [device, viewport] of Object.entries(viewports)) {
  test.describe(device, () => {
    test.use({ viewport });
    for (const screen of screens) {
      if (screen.devices && !screen.devices.includes(device as "phone" | "desktop")) continue;
      test(screen.id, async ({ page, context, browserName, baseURL }) => {
        test.setTimeout(240_000);
        // Другие движки разрешают копирование по самому нажатию.
        if (browserName === "chromium") await context.grantPermissions(["clipboard-read", "clipboard-write"]);
        const open = async () => {
          await openScreen(page, screen);
          await settle(page);
        };
        // Выбранное приложение сайт запоминает: без очистки следующее нажатие
        // началось бы с другого экрана.
        await page.addInitScript(() => {
          try {
            window.localStorage.clear();
          } catch {
            // Пустая страница до перехода: хранилища у неё нет.
          }
        });
        await open();
        const origin = new URL(baseURL ?? "").origin;
        const wrong: string[] = [];
        // С главной раздел открывается прокруткой, с остальных страниц — переходом.
        const zone = screen.path.startsWith("/app")
          ? "cabinet"
          : new URL(screen.path, origin).pathname === "/"
            ? "home"
            : "site";
        const all = (await list(page)).filter((c) => {
          if (!c.frame) return true;
          const key = `${device} ${zone} ${screen.me ? "in" : "out"} ${c.name}`;
          if (pressed.has(key)) return false;
          pressed.add(key);
          return true;
        });
        for (const [i, control] of all.entries()) {
          if (i > 0) await open();
          const problem = await press(page, screen, control, origin);
          if (problem) wrong.push(problem);
        }
        test.info().annotations.push({ type: "нажато", description: String(all.length) });
        expect(wrong).toEqual([]);
      });
    }
  });
}
