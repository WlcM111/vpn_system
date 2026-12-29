import assert from "node:assert/strict";
import { test } from "node:test";
import { safeNext } from "./next.ts";

test("safeNext accepts only pages of this site", () => {
  for (const ok of ["/app", "/app/plans", "/app/pay/1", "/app?x=1", "/connect"]) assert.equal(safeNext(ok), ok);
  for (const bad of [
    null,
    "",
    "//evil.example",
    "https://evil.example",
    "/login",
    "/apple",
    "javascript:alert(1)",
    "/\\evil",
  ])
    assert.equal(safeNext(bad), null, String(bad));
});
