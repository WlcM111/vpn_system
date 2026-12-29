import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [react()],
  build: {
    // Поддержка: Safari 16.4, Chrome и Firefox того же возраста.
    target: ["es2022", "safari16.4", "chrome111", "firefox114"],
    assetsInlineLimit: 0, // data: в стилях и скриптах запрещает CSP
    modulePreload: { polyfill: false },
  },
});
