/** Рисунки акции: подарок и гирлянда по верхнему краю баннера. */

export function Gift() {
  return (
    <svg className="gift" viewBox="0 0 96 96" aria-hidden="true" focusable="false">
      <path d="M16 46h64v34a8 8 0 0 1-8 8H24a8 8 0 0 1-8-8z" fill="#c8b5ff" />
      <path d="M66 46h14v34a8 8 0 0 1-8 8h-6z" fill="#ab92f7" />
      <rect x="10" y="32" width="76" height="18" rx="6" fill="#efe7ff" />
      <path d="M41 32h14v56H41z" fill="#ffd66b" />
      <path
        d="M48 32C34 32 24 26 26 17c2-8 14-8 18 0 2.4 4.6 4 9.5 4 15zM48 32c14 0 24-6 22-15-2-8-14-8-18 0-2.4 4.6-4 9.5-4 15z"
        fill="none"
        stroke="#ffd66b"
        strokeWidth="6"
        strokeLinejoin="round"
      />
    </svg>
  );
}

/** Узор повторяется, поэтому гирлянда есть у баннера любой ширины. */
export function Garland() {
  return (
    <svg className="garland" height="30" aria-hidden="true" focusable="false">
      <pattern id="garland" width="132" height="30" patternUnits="userSpaceOnUse">
        <path d="M-2 2Q66 26 134 2" fill="none" stroke="#2f1b68" strokeWidth="2.5" />
        <circle cx="22" cy="15" r="5" fill="#ffd66b" />
        <circle cx="52" cy="20" r="5" fill="#ff86c3" />
        <circle cx="82" cy="20" r="5" fill="#c8b5ff" />
        <circle cx="112" cy="15" r="5" fill="#fff" />
      </pattern>
      <rect width="100%" height="30" fill="url(#garland)" />
    </svg>
  );
}
