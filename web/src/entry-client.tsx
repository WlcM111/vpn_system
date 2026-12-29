import { StrictMode } from "react";
import { hydrateRoot } from "react-dom/client";
import { App } from "./app/app.tsx";
import type { PageData } from "./lib/types.ts";
import "./styles/index.css";

const root = document.getElementById("root");
const raw = document.getElementById("hv-data")?.textContent;
if (root && raw) {
  hydrateRoot(
    root,
    <StrictMode>
      <App
        data={JSON.parse(raw) as PageData}
        // Параметры адреса сборке неизвестны: первый кадр совпадает с готовой
        // разметкой, а роутер добавит их сразу после подключения.
        place={{ path: window.location.pathname, search: "" }}
      />
    </StrictMode>,
  );
}
