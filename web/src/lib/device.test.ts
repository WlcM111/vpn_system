import assert from "node:assert/strict";
import { test } from "node:test";
import { detectPlatform } from "./device.ts";

test("detectPlatform", () => {
  for (const [ua, touch, want] of [
    ["Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 Safari/604.1", 5, "ios"],
    ["Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Safari/605.1.15", 5, "ios"],
    ["Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Safari/605.1.15", 0, "macos"],
    ["Mozilla/5.0 (Linux; Android 15) AppleWebKit/537.36 Chrome/141.0 Mobile Safari/537.36", 5, "android"],
    ["Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/141.0 Safari/537.36", 0, "windows"],
    ["Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/141.0 Safari/537.36", 0, "linux"],
  ] as const) {
    assert.equal(detectPlatform(ua, touch), want, ua);
  }
  // Один и тот же браузер: планшет Android в режиме «Версия для ПК» и ноутбук с
  // сенсорным экраном отличаются только главным указателем.
  const desktop = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/141.0 Safari/537.36";
  assert.equal(detectPlatform(desktop, 10, true), "android");
  assert.equal(detectPlatform(desktop, 10, false), "linux");
});
