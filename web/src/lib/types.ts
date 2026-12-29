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
  install_url: string;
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
  platforms: { id: PlatformId; title: string }[];
  offers: Record<PlatformId, Offer[]>;
  apps: Record<string, VpnApp>;
  region_guide: RegionGuide;
  checked_at: string;
  legal: { key: string; title: string }[];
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

export type Me = { signed_in: false } | { signed_in: true; account: Account; access: Access };

export type ChallengeKind = "email" | "telegram";
export type Purpose = "login" | "link" | "reauth";

export interface Challenge {
  id: string;
  kind: ChallengeKind;
  purpose: Purpose;
  email?: string;
  bot_url?: string;
  bot_qr?: string[];
  code_sent: boolean;
  resend_in: number;
  expires_in: number;
}

export interface VerifyResult {
  purpose: Purpose;
  created?: boolean;
  link?: "linked" | "already" | "merged" | "conflict" | "occupied";
  conflict_id?: number;
}

export interface ConnectLink {
  platform: PlatformId;
  app: string;
  import_url?: string;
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
  pay_url?: string;
  plan_code?: string;
  days?: number;
  amount_rub?: string;
  expires_at?: string;
  applied: boolean;
  slow: boolean;
}

export interface HistoryItem {
  kind: "payment" | "grant";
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
