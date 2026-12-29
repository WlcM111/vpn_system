/**
 * Проверяет адрес для возврата после входа: только страницы этого сайта.
 * «//evil.example» и «https://…» отбрасываются.
 */
export function safeNext(value: string | null): string | null {
  return value && /^\/(app|connect)(\/|\?|$)/.test(value) ? value : null;
}
