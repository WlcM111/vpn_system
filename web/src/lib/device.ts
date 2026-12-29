import type { PlatformId } from "./types.ts";

/**
 * Определяет устройство, на котором открыт сайт. finger — главный указатель
 * неточный: экран нажимают пальцем.
 */
export function detectPlatform(userAgent: string, touchPoints: number, finger = false): PlatformId {
  if (/iPhone|iPod/.test(userAgent)) return "ios";
  // iPadOS представляется компьютером Mac, но у Mac нет сенсорного экрана.
  if (/iPad/.test(userAgent) || (/Macintosh/.test(userAgent) && touchPoints > 1)) return "ios";
  if (/Android/.test(userAgent)) return "android";
  // Планшет или телефон Android в режиме «Версия для ПК» представляется Linux.
  // У ноутбука с сенсорным экраном главный указатель — мышь или тачпад.
  if (/X11|Linux/.test(userAgent) && touchPoints > 1 && finger) return "android";
  if (/Windows/.test(userAgent)) return "windows";
  if (/Macintosh/.test(userAgent)) return "macos";
  if (/Linux|X11|CrOS/.test(userAgent)) return "linux";
  return "ios";
}

export const currentPlatform = (): PlatformId =>
  detectPlatform(navigator.userAgent, navigator.maxTouchPoints, window.matchMedia("(pointer: coarse)").matches);

export const isPhone = (p: PlatformId): boolean => p === "ios" || p === "android";
