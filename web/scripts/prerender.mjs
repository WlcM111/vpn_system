// Готовит страницы: разметка публичных экранов собирается заранее, чтобы
// первый экран был виден до загрузки скриптов. Значения, которые зависят от
// настроек сервера, заменяются метками {{имя}} — их подставляет web-gateway
// (internal/web_gateway/pages.go).
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { brotliCompressSync, constants, gzipSync } from "node:zlib";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const dist = path.join(root, "dist");
const { render } = await import(path.join(root, "dist-ssr", "entry-server.js"));
const catalog = JSON.parse(await readFile(path.join(root, "src", "catalog.json"), "utf8"));

const config = {
  ...catalog,
  bot: "{{bot}}",
  friend_rule: "{{friend_rule}}",
  device_rule: "{{device_rule}}",
  support: { email: "{{support_email}}", telegram: "{{support_telegram}}" },
  plans: catalog.plans.map((p) => ({ ...p, price_rub: `{{price:${p.code}}}`, month_rub: `{{month:${p.code}}}` })),
  offers: Object.fromEntries(
    Object.entries(catalog.offers).map(([platform, offers]) => [
      platform,
      offers.map((o) => (o.install_url ? { ...o, install_url: `{{install:${platform}:${o.app}}}` } : o)),
    ]),
  ),
};
// Во время акции у страниц другая разметка: готовятся оба варианта, а сервер
// выбирает нужный (pages/ или pages/promo/).
const promo = {
  title: "{{promo:title}}",
  offer: "{{promo:offer}}",
  until: "{{promo:until}}",
  note: "{{promo:note}}",
  ends_at: "",
  days: Object.fromEntries(catalog.plans.map((p) => [p.code, `{{promo:${p.code}}}`])),
};
const document = { key: "{{document_key}}", title: "{{document_title}}", html: "{{document_html}}" };

const pages = [
  { file: "home", url: "/" },
  { file: "login", url: "/login" },
  { file: "help", url: "/help" },
  { file: "apple-region", url: "/help/apple-region" },
  { file: "connect", url: "/connect" },
  { file: "legal", url: "/legal/{{document_key}}", document },
  { file: "app", url: "/app" },
  { file: "404", url: "/404" },
];

const template = await readFile(path.join(dist, "index.html"), "utf8");
await rm(path.join(dist, "index.html"));
await mkdir(path.join(dist, "pages", "promo"), { recursive: true });
const attribute = (s) => s.replaceAll("&", "&amp;").replaceAll('"', "&quot;").replaceAll("<", "&lt;");
const variants = pages.flatMap((page) => [
  { ...page, config },
  { ...page, file: `promo/${page.file}`, config: { ...config, promo } },
]);
for (const page of variants) {
  const { html, title, description } = render(page.url, {
    config: page.config,
    ...(page.document ? { document } : {}),
  });
  const out = template
    .replace("<!--title-->", () => attribute(title))
    .replace("<!--meta-->", () =>
      description
        ? `<meta name="description" content="${attribute(description)}">`
        : '<meta name="robots" content="noindex">',
    )
    .replace("<!--app-->", () => html)
    .replace("<!--data-->", () => "{{data}}");
  if (/<!--(title|meta|app|data)-->/.test(out)) throw new Error(`${page.file}: template is not filled`);
  await writeFile(path.join(dist, "pages", `${page.file}.html`), out);
}

// Сжатые копии: сервер отдаёт их готовыми.
for (const entry of await readdir(dist, { recursive: true, withFileTypes: true })) {
  const file = path.join(entry.parentPath, entry.name);
  if (!entry.isFile() || !/\.(js|css|svg|webmanifest|txt)$/.test(entry.name)) continue;
  const body = await readFile(file);
  if (body.length < 512) continue;
  await writeFile(`${file}.gz`, gzipSync(body, { level: 9 }));
  await writeFile(`${file}.br`, brotliCompressSync(body, { params: { [constants.BROTLI_PARAM_QUALITY]: 11 } }));
}
await rm(path.join(root, "dist-ssr"), { recursive: true });
console.log(`prerendered ${variants.length} pages`);
