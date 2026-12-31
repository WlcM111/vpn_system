import type { ComponentType } from "react";
import { useEffect } from "react";
import { useFieldInSight } from "../lib/hooks.ts";
import type { PageData } from "../lib/types.ts";
import { Cabinet } from "../screens/cabinet.tsx";
import { CabinetConnect, TicketConnect } from "../screens/connect.tsx";
import { Devices } from "../screens/devices.tsx";
import { Friends } from "../screens/friends.tsx";
import { AppleRegion, Help, Legal, NotFound } from "../screens/help.tsx";
import { History } from "../screens/history.tsx";
import { Landing } from "../screens/landing.tsx";
import { Login } from "../screens/login.tsx";
import { Pay } from "../screens/pay.tsx";
import { Plans } from "../screens/plans.tsx";
import { Settings } from "../screens/settings.tsx";
import { DataProvider, usePageData } from "./data.tsx";
import { CabinetLayout, PublicLayout } from "./layout.tsx";
import { type Place, RouterProvider, useRouter } from "./router.tsx";
import { SessionProvider } from "./session.tsx";

interface Route {
  title: string;
  description?: string;
  screen: ComponentType;
}

const publicRoutes: Record<string, Route> = {
  "/": {
    title: "House VPN — интернет под защитой",
    description:
      "VPN для телефона и компьютера: шифрует и защищает трафик. Безлимитный трафик и высокая скорость. 7 дней бесплатно без карты, разовая оплата без автосписаний.",
    screen: Landing,
  },
  "/login": { title: "Вход — House VPN", description: "Вход в House VPN по одноразовому коду.", screen: Login },
  "/connect": { title: "Подключение — House VPN", screen: TicketConnect },
  "/help": { title: "Помощь — House VPN", description: "Помощь с подключением и поддержка House VPN.", screen: Help },
  "/help/apple-region": {
    title: "Как сменить страну App Store — House VPN",
    description: "Как сменить страну Аккаунта Apple, чтобы загрузить Happ или INCY, и как обойтись без этого.",
    screen: AppleRegion,
  },
};

const cabinetRoutes: Record<string, Route> = {
  "/app": { title: "Кабинет — House VPN", screen: Cabinet },
  "/app/connect": { title: "Подключение — House VPN", screen: CabinetConnect },
  "/app/devices": { title: "Устройства — House VPN", screen: Devices },
  "/app/plans": { title: "Тарифы — House VPN", screen: Plans },
  "/app/history": { title: "История — House VPN", screen: History },
  "/app/friends": { title: "Друзья — House VPN", screen: Friends },
  "/app/settings": { title: "Настройки — House VPN", screen: Settings },
};

const payRoute: Route = { title: "Оплата — House VPN", screen: Pay };
const missing: Route = { title: "Страница не найдена — House VPN", screen: NotFound };

/** Находит экран по адресу. */
export function resolve(path: string, data: PageData): Route & { cabinet: boolean } {
  const known = publicRoutes[path];
  if (known) return { ...known, cabinet: false };
  const inside = cabinetRoutes[path];
  if (inside) return { ...inside, cabinet: true };
  if (/^\/app\/pay\/[^/]+$/.test(path)) return { ...payRoute, cabinet: true };
  const [, folder, key, rest] = path.split("/");
  if (folder === "legal" && key && rest === undefined) {
    const title =
      data.document?.key === key ? data.document.title : data.config.legal.find((d) => d.key === key)?.title;
    if (title) return { title: `${title} — House VPN`, screen: Legal, cabinet: false };
  }
  return { ...missing, cabinet: false };
}

function Screen() {
  const { path } = useRouter();
  const route = resolve(path, usePageData());
  useEffect(() => {
    document.title = route.title;
  }, [route.title]);
  useFieldInSight();
  const Layout = route.cabinet ? CabinetLayout : PublicLayout;
  // key: у нового адреса состояние экрана начинается заново.
  return (
    <Layout>
      <route.screen key={path} />
    </Layout>
  );
}

export function App({ data, place }: { data: PageData; place: Place }) {
  return (
    <DataProvider data={data}>
      <RouterProvider initial={place}>
        <SessionProvider>
          <Screen />
        </SessionProvider>
      </RouterProvider>
    </DataProvider>
  );
}
