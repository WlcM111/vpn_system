/** Откуда пришёл человек: метки в ссылках на сайт и в бота, приглашения, переход с сайта в бот. */
import { accountByEmail, BOT, expect, loginByEmail, newEmail, sql, TelegramUser, test, until } from "../stand.ts";

// Проверочный браузер называет себя HeadlessChrome, а роботов сайт не считает.
test.use({
  userAgent:
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36",
});

interface Source extends Record<string, unknown> {
  kind: string;
  source: string;
  campaign: string;
  channel: string;
  is_first: boolean;
}
const sourcesOf = (id: string | number) =>
  sql<Source>(
    "SELECT kind, source, campaign, channel, is_first FROM account_sources WHERE account_id = $1 ORDER BY id",
    id,
  );
const code = () => `e2e_${Math.random().toString(36).slice(2, 10)}`;

test("метка в ссылке на сайт доживает до регистрации, поздняя её не заменяет, посещение посчитано один раз", async ({
  page,
}) => {
  const label = code();
  await page.goto(`/?from=${label}`);
  await page.goto("/help");
  await page.goto(`/?from=${code()}`);
  const email = newEmail("source");
  await loginByEmail(page, email);
  expect(await sourcesOf(await accountByEmail(email))).toEqual([
    { kind: "link", source: label, campaign: "", channel: "site", is_first: true },
  ]);
  const [visits] = await until("посещение записано", async () => {
    const rows = await sql<{ visits: number }>("SELECT visits FROM source_visits WHERE source = $1", label);
    return rows.length > 0 && rows;
  });
  expect(visits?.visits).toBe(1);
});

test("рекламная разметка с сайта переходит в бот вместе с человеком", async ({ page }) => {
  const label = code();
  await page.goto(`/?utm_source=${label}&utm_medium=cpc&utm_campaign=newyear`);
  const link = page.getByRole("contentinfo").getByRole("link", { name: `@${BOT}` });
  await expect(link).toHaveAttribute("href", "/go/bot");
  const answer = await page.request.get("/go/bot", { maxRedirects: 0 });
  expect(answer.status()).toBe(302);
  const start = new URL(answer.headers().location ?? "").searchParams.get("start") ?? "";
  expect(start.length).toBeLessThanOrEqual(64);

  const user = new TelegramUser();
  await user.ask(`/start ${start}`, (m) => m.buttons.length > 0);
  expect(await sourcesOf(user.id)).toEqual([
    { kind: "utm", source: label, campaign: "newyear", channel: "site", is_first: true },
  ]);
});

test("бот: метка, приглашение друга и приход без метки", async () => {
  const label = code();
  const [tagged, plain] = [new TelegramUser(), new TelegramUser()];
  await tagged.ask(`/start s_${label}`, (m) => m.buttons.length > 0);
  expect(await sourcesOf(tagged.id)).toEqual([
    { kind: "link", source: label, campaign: "", channel: "bot", is_first: true },
  ]);

  await plain.ask("/start", (m) => m.buttons.length > 0);
  // Возврат по чужой метке не переписывает первый приход.
  await plain.ask(`/start s_${label}`, (m) => m.buttons.length > 0);
  expect(await sourcesOf(plain.id)).toEqual([
    { kind: "direct", source: "", campaign: "", channel: "bot", is_first: true },
    { kind: "link", source: label, campaign: "", channel: "bot", is_first: false },
  ]);

  const invite = await tagged.ask("🎁 Реферальная программа", /ref_/);
  const ref = /start=(ref_\w+)/.exec(JSON.stringify(invite))?.[1] ?? "";
  const friend = new TelegramUser();
  await friend.ask(`/start ${ref}`, (m) => m.buttons.length > 0);
  expect(await sourcesOf(friend.id)).toEqual([
    { kind: "referral", source: ref.slice(4), campaign: "", channel: "bot", is_first: true },
  ]);
});
