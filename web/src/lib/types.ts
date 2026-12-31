/** Ответы API и настройки страницы. Поля повторяют internal/web_gateway. */

export type PlatformId = "ios" | "android" | "windows" | "macos" | "linux";

export interface Plan {
  code: string;
  title: string;
  days: number;
  price_rub: string;
  month_rub: string;
}

export interface Offer {
  app: string;
  /** Нет — скачать приложение сейчас негде, оно есть только у тех, кто успел. */
  install_url?: string;
  store: string;
  recommended?: boolean;
  foreign_store?: boolean;
  note?: string;
  direct: boolean;
}

export interface VpnApp {
  key: string;
  name: string;
  manual: string[];
}

export interface RegionGuide {
  source: string;
  before: string[];
  steps: string[];
  after: string[];
  avoid: string;
}

export interface SiteConfig {
  plans: Plan[];
  bot: string;
  support: { email: string; telegram: string };
  friend_rule: string;
  /** Сколько устройств входит в тариф и сколько стоит следующее. */
  device_rule: string;
  platforms: { id: PlatformId; title: string }[];
  offers: Record<PlatformId, Offer[]>;
  apps: Record<string, VpnApp>;
  region_guide: RegionGuide;
  checked_at: string;
  legal: { key: string; title: string }[];
  promo?: Promo;
}

/** Бонус за покупку: дни акции прибавляются к оплаченным. */
export interface Promo {
  title: string;
  /** Готовые фразы: «30 дней в подарок к любой покупке», «до 3 января включительно». */
  offer: string;
  until: string;
  note: string;
  ends_at: string;
  days: Record<string, number>;
}

export interface LegalDocument {
  key: string;
  title: string;
  html: string;
}

/** Данные, которые сервер кладёт в страницу. */
export interface PageData {
  config: SiteConfig;
  document?: LegalDocument;
}

export type AccessState = "none" | "trial" | "active" | "grace" | "expired";

export interface Access {
  state: AccessState;
  until?: string;
  days_left: number;
  plan_code?: string;
  trial_available: boolean;
  seen?: string;
}

export interface Account {
  email?: string;
  telegram?: { username?: string; name?: string };
  tips: boolean;
  confirmed: boolean;
}

export type Me =
  | { signed_in: false }
  /** bonus_spent — бонус действующей акции уже получен. */
  | { signed_in: true; account: Account; access: Access; bonus_spent?: boolean };

export type ChallengeKind = "email" | "telegram";
export type Purpose = "login" | "link" | "reauth";

export interface Challenge {
  id: string;
  kind: ChallengeKind;
  purpose: Purpose;
  email?: string;
  username?: string;
  bot_url?: string;
  bot_qr?: string[];
  /** Код сразу отправляет бот, ссылка на него нужна как запасная. */
  direct?: boolean;
  code_sent: boolean;
  resend_in: number;
  expires_in: number;
}

export interface VerifyResult {
  purpose: Purpose;
  created?: boolean;
  link?: "linked" | "already" | "merged" | "conflict" | "occupied";
  conflict_id?: number;
  /** Почему два аккаунта не объединить. */
  reason?: "both_paid" | "grace" | "other_login";
  /** Как сложились права двух аккаунтов; нет — складывать было нечего. */
  merge?: {
    until?: string;
    added_days: number;
    trial_dropped: boolean;
    displaced?: string[];
    refresh: boolean;
  };
}

export interface Device {
  id: number;
  status: "active" | "waiting" | "blocked";
  reason?: "limit" | "displaced" | "rotated" | "trial_used" | "owner";
  name: string;
  phone: boolean;
  details?: string;
  /** Короткий код: по нему различаются одинаковые телефоны. */
  code?: string;
  added?: string;
  used: string;
}

/** Что можно оплатить: места и до какого дня. */
export interface PlaceOffer {
  rub: number;
  count: number;
  until: string;
}

export interface DevicesView {
  enforced: boolean;
  included: number;
  limit: number;
  free: number;
  live: boolean;
  devices: Device[];
  /** Прежний общий ключ, если им ещё пользуются. */
  shared?: { id: number; until: string };
  /** Мест сверх тарифа: оплачено сейчас, войдёт в следующую оплату, не войдёт. */
  extra: number;
  extra_until?: string;
  renewing: number;
  leaving: number;
  /** Цена места: «29 ₽ за 30 дней». */
  rate: string;
  add?: PlaceOffer;
  add_refusal?: "no_subscription" | "trial" | "grace" | "max" | "off";
  extend?: PlaceOffer;
  /** Доплата за места к каждому тарифу, рубли. */
  plan_extra?: Record<string, number>;
}

/** Устройство, которое только что обновило подписку. */
export interface RecentDevice {
  name: string;
  status: Device["status"];
  reason?: Device["reason"];
  at: string;
  traffic?: string;
}

export interface ConnectLink {
  platform: PlatformId;
  app: string;
  import_url?: string;
  /** Остальные приложения этого устройства, которые открываются по ссылке. */
  others?: { app: string; import_url: string }[];
  subscription_url: string;
  qr: string[];
  handoff_url: string;
  handoff_qr: string[];
  until?: string;
  seen?: string;
}

export type OrderState =
  "preparing" | "awaiting" | "paid" | "canceled" | "expired" | "failed" | "unavailable" | "review" | "refunded";

export interface Checkout {
  state: OrderState;
  /** plan — тариф, devices — только места под устройства. */
  kind: "plan" | "devices";
  places?: number;
  places_until?: string;
  pay_url?: string;
  plan_code?: string;
  days?: number;
  amount_rub?: string;
  expires_at?: string;
  /** Дни по акции: до оплаты обещанные, после неё начисленные. */
  bonus_days?: number;
  /** Доступ уже заканчивался и включён заново: приложению нужно переподключиться. */
  resumed?: boolean;
  applied: boolean;
  slow: boolean;
}

export interface HistoryItem {
  kind: "payment" | "devices" | "grant";
  places?: number;
  state?: OrderState;
  source?: string;
  at: string;
  plan_code?: string;
  days: number;
  amount_rub?: string;
  provider?: string;
  channel?: string;
  until?: string;
  order_id?: string;
}

export interface Friends {
  invited: number;
  available_months: number;
  site_url: string;
  bot_url: string;
}

export interface SessionInfo {
  id: number;
  label: string;
  created: string;
  last_seen: string;
  current: boolean;
}
