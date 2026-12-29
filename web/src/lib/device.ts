import type { PlatformId } from "./types.ts";

/** Определяет устройство, на котором открыт сайт. */
export function detectPlatform(userAgent: string, touchPoints: number): PlatformId {
  if (/iPhone|iPod/.test(userAgent)) return "ios";
  // iPadOS представляется компьютером Mac, но у Mac нет сенсорного экрана.
  if (/iPad/.test(userAgent) || (/Macintosh/.test(userAgent) && touchPoints > 1)) return "ios";
  if (/Android/.test(userAgent)) return "android";
  if (/Windows/.test(userAgent)) return "windows";
  if (/Macintosh/.test(userAgent)) return "macos";
  if (/Linux|X11|CrOS/.test(userAgent)) return "linux";
  return "ios";
}

export const currentPlatform = (): PlatformId => detectPlatform(navigator.userAgent, navigator.maxTouchPoints);

export const isPhone = (p: PlatformId): boolean => p === "ios" || p === "android";
