/** Склонение: plural(5, "день", "дня", "дней") → «дней». */
export function plural(n: number, one: string, few: string, many: string): string {
  const tens = Math.abs(n) % 100;
  const units = tens % 10;
  if (tens >= 11 && tens <= 14) return many;
  if (units === 1) return one;
  if (units >= 2 && units <= 4) return few;
  return many;
}

/** «7 дней» с неразрывным пробелом. */
export const days = (n: number): string => `${n}\u00a0${plural(n, "день", "дня", "дней")}`;

const MONTHS = [
  "января",
  "февраля",
  "марта",
  "апреля",
  "мая",
  "июня",
  "июля",
  "августа",
  "сентября",
  "октября",
  "ноября",
  "декабря",
];

const pad = (n: number): string => String(n).padStart(2, "0");

/** «4 января», а если год не текущий — «4 января 2028». */
export function date(iso: string, now: Date = new Date()): string {
  const d = new Date(iso);
  const text = `${d.getDate()}\u00a0${MONTHS[d.getMonth()]}`;
  return d.getFullYear() === now.getFullYear() ? text : `${text}\u00a0${d.getFullYear()}`;
}

/** «сегодня в 14:05», «вчера в 9:30», «4 января в 14:05». */
export function moment(iso: string, now: Date = new Date()): string {
  const d = new Date(iso);
  const time = `${d.getHours()}:${pad(d.getMinutes())}`;
  const start = (x: Date): number => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
  const gap = Math.round((start(now) - start(d)) / 86_400_000);
  if (gap === 0) return `сегодня в\u00a0${time}`;
  if (gap === 1) return `вчера в\u00a0${time}`;
  return `${date(iso, now)} в\u00a0${time}`;
}

/** Срок после слова «до»: «15:14», а если не сегодня — «0:20 29 декабря». */
export function deadline(iso: string, now: Date = new Date()): string {
  const d = new Date(iso);
  const time = `${d.getHours()}:${pad(d.getMinutes())}`;
  return d.toDateString() === now.toDateString() ? time : `${time}\u00a0${date(iso, now)}`;
}

/** «0:45» — обратный отсчёт. */
export const clock = (seconds: number): string => `${Math.floor(seconds / 60)}:${pad(seconds % 60)}`;
