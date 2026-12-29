import assert from "node:assert/strict";
import { test } from "node:test";
import { clock, date, days, deadline, moment, plural } from "./format.ts";

test("plural", () => {
  const word = (n: number) => plural(n, "день", "дня", "дней");
  assert.deepEqual([0, 1, 2, 4, 5, 11, 12, 14, 21, 22, 25, 111, 121].map(word), [
    "дней",
    "день",
    "дня",
    "дня",
    "дней",
    "дней",
    "дней",
    "дней",
    "день",
    "дня",
    "дней",
    "дней",
    "день",
  ]);
  assert.equal(days(7), "7\u00a0дней");
});

test("dates", () => {
  const now = new Date(2026, 11, 28, 18, 0);
  const at = (...a: [number, number, number, number, number]) => new Date(...a).toISOString();
  assert.equal(date(at(2026, 11, 31, 9, 5), now), "31\u00a0декабря");
  assert.equal(date(at(2027, 0, 4, 9, 5), now), "4\u00a0января\u00a02027");
  assert.equal(moment(at(2026, 11, 28, 9, 5), now), "сегодня в\u00a09:05");
  assert.equal(moment(at(2026, 11, 27, 23, 59), now), "вчера в\u00a023:59");
  assert.equal(moment(at(2026, 11, 20, 14, 0), now), "20\u00a0декабря в\u00a014:00");
  assert.equal(deadline(at(2026, 11, 28, 18, 15), now), "18:15");
  assert.equal(deadline(at(2026, 11, 29, 0, 20), now), "0:20\u00a029\u00a0декабря");
});

test("clock", () => {
  assert.deepEqual([0, 5, 59, 60, 605].map(clock), ["0:00", "0:05", "0:59", "1:00", "10:05"]);
});
