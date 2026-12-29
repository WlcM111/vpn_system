import {
  type AnchorHTMLAttributes,
  type ButtonHTMLAttributes,
  type ComponentProps,
  type ReactNode,
  useEffect,
  useId,
  useRef,
  useState,
} from "react";
import { Link } from "../app/router.tsx";
import type { ApiError } from "../lib/api.ts";
import { Icon, type IconName } from "./icons.tsx";

type Tone = "main" | "plain" | "quiet";

interface Look {
  tone?: Tone | undefined;
  icon?: IconName | undefined;
  wide?: boolean | undefined;
}

const look = ({ tone = "main", wide }: Look) => `button button-${tone}${wide ? " button-wide" : ""}`;

const inside = (icon: IconName | undefined, children: ReactNode) => (
  <span className="button-label">
    {icon && <Icon name={icon} />}
    <span>{children}</span>
  </span>
);

type ButtonProps = ButtonHTMLAttributes<HTMLButtonElement> & Look & { busy?: boolean | undefined };

/**
 * Кнопка. Пока действие идёт, она остаётся в порядке обхода и не меняет
 * ширину; повторное нажатие не срабатывает.
 */
export function Button({ tone, icon, wide, busy, children, onClick, type = "button", ...rest }: ButtonProps) {
  return (
    <button
      type={type}
      className={look({ tone, wide })}
      aria-disabled={busy || undefined}
      data-busy={busy || undefined}
      onClick={(event) => {
        if (busy) event.preventDefault();
        else onClick?.(event);
      }}
      {...rest}
    >
      {inside(icon, children)}
      {busy && <span className="button-wait" aria-hidden="true" />}
    </button>
  );
}

export function ButtonLink({ to, tone, icon, wide, children }: Look & { to: string; children: ReactNode }) {
  return (
    <Link to={to} className={look({ tone, wide })}>
      {inside(icon, children)}
    </Link>
  );
}

type OutProps = AnchorHTMLAttributes<HTMLAnchorElement> & Look & { href: string };

/** Кнопка-ссылка на другой сайт или приложение. */
export function ButtonOut({ tone, icon, wide, children, ...rest }: OutProps) {
  return (
    <a className={look({ tone, wide })} rel="noopener noreferrer" {...rest}>
      {inside(icon, children)}
    </a>
  );
}

type FieldProps = ComponentProps<"input"> & {
  label: string;
  hint?: ReactNode;
  error?: string | undefined;
  prefix?: string;
};

export function Field({ label, hint, error, prefix, className = "", ...input }: FieldProps) {
  const id = useId();
  const described = [hint ? `${id}-hint` : "", error ? `${id}-error` : ""].filter(Boolean).join(" ");
  return (
    <div className={`field ${className}`}>
      <label htmlFor={id}>{label}</label>
      <div className="field-box">
        {prefix && (
          <span className="field-prefix" aria-hidden="true">
            {prefix}
          </span>
        )}
        <input id={id} aria-describedby={described || undefined} aria-invalid={error ? true : undefined} {...input} />
      </div>
      {error && (
        <p className="field-error" id={`${id}-error`}>
          <Icon name="alert" />
          <span>{error}</span>
        </p>
      )}
      {hint && (
        <p className="field-hint" id={`${id}-hint`}>
          {hint}
        </p>
      )}
    </div>
  );
}

type NoticeProps = { tone?: keyof typeof noticeIcon; title?: string; children?: ReactNode; action?: ReactNode };

const noticeIcon = { info: "info", wait: "clock", good: "check", error: "alert" } satisfies Record<string, IconName>;

/** Сообщение на странице. Ошибки объявляются программой чтения сразу. */
export function Notice({ tone = "info", title, children, action }: NoticeProps) {
  return (
    <div className={`notice notice-${tone}`} role={tone === "error" ? "alert" : "status"}>
      <Icon name={noticeIcon[tone]} />
      <div>
        {title && <p className="notice-title">{title}</p>}
        {children && <div className="notice-text">{children}</div>}
      </div>
      {action && <div className="notice-action">{action}</div>}
    </div>
  );
}

/** Экран не загрузился: что случилось и кнопка повтора. */
export function LoadError({ error, retry }: { error: ApiError; retry: () => void }) {
  return (
    <Notice
      tone="error"
      title="Не удалось загрузить"
      action={
        <Button tone="plain" icon="refresh" onClick={retry}>
          Попробовать ещё раз
        </Button>
      }
    >
      {error.message}
    </Notice>
  );
}

export function Skeleton({ rows = 3 }: { rows?: number }) {
  return (
    <div className="skeleton" role="status">
      <span className="sr-only">Загружаем…</span>
      {Array.from({ length: rows }, (_, i) => (
        // biome-ignore lint/suspicious/noArrayIndexKey: одинаковые полосы без данных
        <span key={i} className="skeleton-row" aria-hidden="true" />
      ))}
    </div>
  );
}

/** Раскрывающийся блок: стрелка поворачивается, содержимое плавно открывается. */
export function More({ label, className = "", children, ...rest }: ComponentProps<"details"> & { label: string }) {
  return (
    <details className={`more ${className}`} {...rest}>
      <summary>
        <Icon name="chevron" />
        {label}
      </summary>
      {children}
    </details>
  );
}

/** Копирование в буфер с видимым и озвученным подтверждением. */
export function CopyButton({ text, children, tone = "plain" }: { text: string; children: ReactNode; tone?: Tone }) {
  const [state, setState] = useState<"idle" | "done" | "failed">("idle");
  useEffect(() => {
    if (state !== "done") return;
    const timer = setTimeout(() => setState("idle"), 2500);
    return () => clearTimeout(timer);
  }, [state]);
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setState("done");
    } catch {
      setState(legacyCopy(text) ? "done" : "failed");
    }
  };
  return (
    <>
      <Button tone={tone} icon={state === "done" ? "check" : "copy"} onClick={copy}>
        {state === "done" ? "Скопировано" : children}
      </Button>
      <span className="sr-only" role="status">
        {state === "done" ? "Скопировано" : ""}
      </span>
      {state === "failed" && (
        <p className="field-error">
          <Icon name="alert" />
          <span>Браузер не дал скопировать. Нажмите «Показать», выделите ссылку и скопируйте её вручную.</span>
        </p>
      )}
    </>
  );
}

/** Старый способ — для встроенных браузеров без Clipboard API. */
function legacyCopy(text: string): boolean {
  const area = document.createElement("textarea");
  area.value = text;
  area.setAttribute("readonly", "");
  area.className = "sr-only";
  document.body.append(area);
  area.select();
  const ok = document.execCommand("copy");
  area.remove();
  return ok;
}

/** QR-код из строк нулей и единиц: рисуется на месте, без сторонних служб. */
export function Qr({ rows, label }: { rows: string[]; label: string }) {
  const size = rows.length;
  if (!size) return null;
  const path = rows
    .flatMap((row, y) => [...row.matchAll(/1+/g)].map((m) => `M${m.index} ${y}h${m[0].length}v1h-${m[0].length}z`))
    .join("");
  return (
    <svg
      className="qr"
      viewBox={`-3 -3 ${size + 6} ${size + 6}`}
      role="img"
      aria-label={label}
      shapeRendering="crispEdges"
    >
      <rect x="-3" y="-3" width={size + 6} height={size + 6} fill="#fff" />
      <path d={path} fill="#1a0f36" />
    </svg>
  );
}

type DialogProps = { title: string; open: boolean; onClose: () => void; children: ReactNode };

/** Диалог на <dialog>: фокус внутри, Esc и нажатие на фон закрывают. */
export function Dialog({ title, open, onClose, children }: DialogProps) {
  const ref = useRef<HTMLDialogElement>(null);
  const id = useId();
  useEffect(() => {
    const dialog = ref.current;
    if (!dialog) return;
    if (open && !dialog.open) dialog.showModal();
    if (!open && dialog.open) dialog.close();
  }, [open]);
  return (
    // biome-ignore lint/a11y/useKeyWithClickEvents: с клавиатуры диалог закрывает Esc (событие close)
    <dialog
      ref={ref}
      className="dialog"
      aria-labelledby={id}
      onClose={onClose}
      onClick={(event) => {
        if (event.target === ref.current) onClose();
      }}
    >
      {open && (
        <div className="dialog-body">
          <header>
            <h2 id={id}>{title}</h2>
            <button type="button" className="icon-button" aria-label="Закрыть" onClick={onClose}>
              <Icon name="close" />
            </button>
          </header>
          {children}
        </div>
      )}
    </dialog>
  );
}
