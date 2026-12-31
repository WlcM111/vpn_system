/** Постоянные данные для экранов. Все адреса и ссылки вымышленные. */
import catalog from "../../src/catalog.json" with { type: "json" };
import type {
  Access,
  Account,
  Challenge,
  Checkout,
  ConnectLink,
  Device,
  DevicesView,
  Friends,
  HistoryItem,
  Me,
  PlatformId,
  SessionInfo,
} from "../../src/lib/types.ts";

/** «Сейчас» на всех снимках. */
export const NOW = new Date("2026-12-28T12:00:00Z");
const day = 86_400_000;
export const at = (days: number, minutes = 0) => new Date(NOW.getTime() + days * day + minutes * 60_000).toISOString();

export const QR = [
  "111111101110011011111011001111111",
  "100000101011010010100011101000001",
  "101110100001000001000000101011101",
  "101110101111101110000010101011101",
  "101110100010011000001110001011101",
  "100000100000010001111010001000001",
  "111111101010101010101010101111111",
  "000000001111001001111000000000000",
  "101101110111101011110100001001011",
  "001110000100000010111101001101101",
  "111110111011101011001101010111011",
  "101110001000111100101001111101010",
  "110101100011100000111011010111000",
  "111000011010110010110000100100110",
  "111000101001011110110010101110000",
  "110111010110100010011111011111100",
  "101101110000010100011110011011100",
  "000101010001001111000011001011001",
  "111010110000100101001000101110110",
  "001111001101101100000010010010011",
  "100111111000000000110100010001101",
  "111001000110101101111011001001101",
  "001111110100010010100011001000011",
  "011010000100011010111001101100010",
  "100011100011100101000010111110010",
  "000000001001110111110011100011000",
  "111111101011010000010111101010000",
  "100000101000001110001101100011110",
  "101110100011011001011111111110101",
  "101110101001111000101011000101101",
  "101110101000111001101101111101100",
  "100000100001111111100001110110001",
  "111111101111111101110101000010100",
];

const both: Account = {
  email: "anna.petrova@example.org",
  telegram: { username: "anna_petrova", name: "Анна" },
  tips: true,
  confirmed: true,
};
export const accounts = {
  both,
  emailOnly: { email: "anna.petrova@example.org", tips: true, confirmed: true } satisfies Account,
  telegramOnly: { telegram: { username: "anna_petrova", name: "Анна" }, tips: true, confirmed: true } satisfies Account,
  /** Самые длинные допустимые значения. */
  long: {
    email: "konstantin.konstantinopolskiy-voznesenskiy+housevpn@mail.podrazdelenie.example.org",
    telegram: { username: "konstantinopolskiy_voznesenskiy_", name: "Константин Константинопольский-Вознесенский" },
    tips: true,
    confirmed: true,
  } satisfies Account,
};

export const access = {
  none: { state: "none", days_left: 0, trial_available: true },
  trialNew: { state: "trial", until: at(7), days_left: 7, trial_available: false },
  trialUsed: { state: "trial", until: at(3), days_left: 3, trial_available: false, seen: at(0, -90) },
  active: {
    state: "active",
    until: at(64),
    days_left: 64,
    plan_code: "quarterly_90d",
    trial_available: false,
    seen: at(-1, -200),
  },
  activeSoon: {
    state: "active",
    until: at(4),
    days_left: 4,
    plan_code: "monthly_30d",
    trial_available: false,
    seen: at(0, -12),
  },
  grace: {
    state: "grace",
    until: at(2),
    days_left: 2,
    plan_code: "monthly_30d",
    trial_available: false,
    seen: at(0, -12),
  },
  expired: {
    state: "expired",
    until: at(-9),
    days_left: 0,
    plan_code: "monthly_30d",
    trial_available: false,
    seen: at(-10),
  },
} satisfies Record<string, Access>;

export const signedIn = (a: Access, account: Account = accounts.both): Me => ({ signed_in: true, account, access: a });

export const emailChallenge: Challenge = {
  id: "5b0c2f5e-3f0e-4c0a-9d0f-0a4c2f5e3f0e",
  kind: "email",
  purpose: "login",
  email: "anna.petrova@example.org",
  code_sent: true,
  resend_in: 60,
  expires_in: 600,
};
export const telegramChallenge: Challenge = {
  id: "7d1e4a6c-8b2f-4e5d-a1c3-9f7b5d3e1a2c",
  kind: "telegram",
  purpose: "login",
  bot_url: "https://t.me/house_e2e_bot?start=wprimer",
  bot_qr: QR,
  code_sent: false,
  resend_in: 0,
  expires_in: 600,
};
/** Код отправляет бот — сразу, владельцу введённого имени. */
export const directChallenge: Challenge = {
  ...telegramChallenge,
  username: "anna_petrova",
  direct: true,
  code_sent: true,
  resend_in: 60,
};

const subscription = "https://sub.example.com/sub/primer-lichnoy-ssylki";
const schemes: Record<string, string> = {
  v2rage: "v2rage://import?url=",
  happ: "happ://add/",
  incy: "incy://add/",
  v2raytun: "v2raytun://import/",
};
/** Ссылки, которые открывают приложения этого устройства; Happ на Linux так не умеет. */
const importUrls = (platform: PlatformId) =>
  catalog.offers[platform]
    .filter((o) => platform !== "linux" || o.app !== "happ")
    .map((o) => ({ app: o.app, import_url: `${schemes[o.app]}${encodeURIComponent(subscription)}` }));
export const link = (platform: PlatformId, app: string): ConnectLink => ({
  platform,
  app,
  ...importUrls(platform).find((o) => o.app === app),
  others: importUrls(platform).filter((o) => o.app !== app),
  subscription_url: subscription,
  qr: QR,
  handoff_url: "https://house.example.com/connect#t=primer&other",
  handoff_qr: QR,
  until: at(7),
});

const order: Checkout = {
  state: "awaiting",
  kind: "plan",
  pay_url: "https://pay.example.com/primer",
  plan_code: "quarterly_90d",
  days: 90,
  amount_rub: "249",
  expires_at: at(0, 14),
  applied: false,
  slow: false,
};
const placeOrder: Checkout = {
  state: "awaiting",
  kind: "devices",
  places: 1,
  places_until: at(64),
  pay_url: "https://pay.example.com/primer",
  days: 64,
  amount_rub: "62",
  expires_at: at(0, 14),
  applied: false,
  slow: false,
};
export const orders = {
  preparing: { state: "preparing", kind: "plan", applied: false, slow: false },
  slow: { state: "preparing", kind: "plan", applied: false, slow: true },
  awaiting: order,
  received: { ...order, state: "paid" },
  paid: { ...order, state: "paid", applied: true },
  canceled: { ...order, state: "canceled" },
  expired: { ...order, state: "expired" },
  failed: { ...order, state: "failed" },
  unavailable: { state: "unavailable", kind: "plan", applied: false, slow: false },
  withPlaces: { ...order, amount_rub: "423", places: 2 },
  place: placeOrder,
  placePaid: { ...placeOrder, state: "paid", applied: true },
  placeRefused: { state: "unavailable", kind: "devices", applied: false, slow: false },
  refunded: { ...order, state: "refunded" },
  review: { ...order, state: "review" },
} satisfies Record<string, Checkout>;

const phone = (id: number, name: string, code: string, more: Partial<Device> = {}): Device => ({
  id,
  status: "active",
  name,
  phone: true,
  details: "iOS 18.2 · v2RAGE 2.4",
  code,
  added: at(-30 + id),
  used: at(0, -8 * id),
  ...more,
});
const three = [
  phone(1, "iPhone 15 Pro", "A1B2"),
  phone(2, "Pixel 8", "77C0", { details: "Android 15 · v2RayTun 2.3.5" }),
  phone(3, "Windows 11", "5D3E", { phone: false, details: "Windows 11 · Happ 3.18.3", used: at(-1, -90) }),
];
const usual: DevicesView = {
  enforced: true,
  included: 5,
  limit: 5,
  free: 2,
  live: true,
  devices: three,
  extra: 0,
  renewing: 0,
  leaving: 0,
  rate: "29 ₽ за 30 дней",
  add: { rub: 62, count: 1, until: at(64) },
};
/** Всё сразу: места сверх тарифа, лишнее устройство, убранные, прежний общий ключ. */
const crowded: DevicesView = {
  ...usual,
  limit: 7,
  free: 0,
  devices: [
    ...three,
    phone(4, "iPad Air (5-го поколения)", "0C1D", { details: "iPadOS 18.2 · INCY 3.1" }),
    phone(5, "iPhone 15 Pro", "E9F4"),
    phone(6, "Redmi Note 13 Pro+ 5G «Полуночный чёрный», вторая SIM-карта", "2A2A", {
      details: "Android 14 · Happ 3.18.3",
    }),
    phone(7, "MacBook Pro", "B0B0", { phone: false, details: "macOS 15.2 · INCY 3.1" }),
    phone(8, "Samsung Galaxy S24", "4F4F", { status: "waiting", reason: "limit", details: "Android 15 · INCY 3.1" }),
    phone(9, "Старый телефон", "9C9C", { status: "blocked", reason: "owner", used: at(-12) }),
  ],
  shared: { id: 40, until: at(26) },
  extra: 2,
  extra_until: at(20),
  renewing: 1,
  leaving: 1,
  extend: { rub: 43, count: 1, until: at(64) },
  plan_extra: { monthly_30d: 29, quarterly_90d: 58, semiannual_180d: 145, annual_360d: 319 },
};
export const devices = {
  usual,
  crowded,
  /** Место освободилось: первое устройство убрано. */
  freed: {
    ...usual,
    free: 3,
    devices: three.map((d) => (d.id === 1 ? { ...d, status: "blocked", reason: "owner" } : d)),
  },
  trial: { ...usual, add: undefined, add_refusal: "trial" },
  none: { ...usual, live: false, devices: [], free: 5, add: undefined, add_refusal: "no_subscription" },
  places: { ...usual, limit: 7, free: 4, extra: 2, extra_until: at(64), renewing: 2, plan_extra: crowded.plan_extra },
} satisfies Record<string, DevicesView | object> as unknown as Record<string, DevicesView>;

export const history: HistoryItem[] = [
  {
    kind: "devices",
    state: "paid",
    at: at(-1),
    days: 64,
    places: 1,
    amount_rub: "62",
    provider: "platega",
    channel: "web",
  },
  {
    kind: "payment",
    state: "awaiting",
    at: at(0, -3),
    plan_code: "monthly_30d",
    days: 30,
    amount_rub: "89",
    provider: "platega",
    channel: "web",
    order_id: "0f6a8c1e-52b7-4b0e-8f39-6f1d2c3b4a59",
  },
  { kind: "grant", source: "referral", at: at(-3), days: 30, until: at(64) },
  {
    kind: "payment",
    state: "paid",
    at: at(-20),
    plan_code: "quarterly_90d",
    days: 90,
    amount_rub: "249",
    provider: "yookassa",
    channel: "bot",
  },
  {
    kind: "payment",
    state: "canceled",
    at: at(-20, -40),
    plan_code: "quarterly_90d",
    days: 90,
    amount_rub: "249",
    provider: "platega",
    channel: "bot",
  },
  {
    kind: "payment",
    state: "review",
    at: at(-31),
    plan_code: "monthly_30d",
    days: 30,
    amount_rub: "89",
    provider: "platega",
    channel: "web",
  },
  {
    kind: "payment",
    state: "refunded",
    at: at(-60),
    plan_code: "annual_360d",
    days: 360,
    amount_rub: "799",
    provider: "cryptobot",
    channel: "bot",
  },
  { kind: "grant", source: "trial", at: at(-70), days: 7, until: at(-63) },
];

export const friends: Friends = {
  invited: 3,
  available_months: 2,
  site_url: "https://house.example.com/?ref=k3m9x2pa",
  bot_url: "https://t.me/house_e2e_bot?start=ref_k3m9x2pa",
};

export const sessions: SessionInfo[] = [
  { id: 1, label: "Safari на iPhone", created: at(-2), last_seen: at(0, -1), current: true },
  { id: 2, label: "Chrome на Windows", created: at(-12), last_seen: at(-1, -130), current: false },
  { id: 3, label: "Firefox на Linux", created: at(-30), last_seen: at(-9), current: false },
];
