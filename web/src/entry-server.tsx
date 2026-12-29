import { StrictMode } from "react";
import { renderToString } from "react-dom/server";
import { App, resolve } from "./app/app.tsx";
import type { PageData } from "./lib/types.ts";

/** Разметка страницы для сборки (scripts/prerender.mjs). */
export function render(path: string, data: PageData): { html: string; title: string; description: string | undefined } {
  const route = resolve(path, data);
  return {
    html: renderToString(
      <StrictMode>
        <App data={data} place={{ path, search: "" }} />
      </StrictMode>,
    ),
    title: route.title,
    description: route.description,
  };
}
