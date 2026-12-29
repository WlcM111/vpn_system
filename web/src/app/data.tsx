import { createContext, type ReactNode, use } from "react";
import type { PageData, SiteConfig } from "../lib/types.ts";

const DataContext = createContext<PageData | null>(null);

export function DataProvider({ data, children }: { data: PageData; children: ReactNode }) {
  return <DataContext value={data}>{children}</DataContext>;
}

export function usePageData(): PageData {
  const data = use(DataContext);
  if (!data) throw new Error("page data is missing");
  return data;
}

export const useConfig = (): SiteConfig => usePageData().config;
