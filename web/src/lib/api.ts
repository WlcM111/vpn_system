/** Ошибка API. `code` — для логики, `message` — готовый текст для человека. */
export class ApiError extends Error {
  readonly code: string;
  readonly status: number;
  readonly details: Readonly<Record<string, unknown>>;

  constructor(status: number, code: string, message: string, details: Record<string, unknown> = {}) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

const OFFLINE = "Нет связи с сайтом. Проверьте интернет и попробуйте ещё раз.";
const BROKEN = "Сервис временно недоступен. Попробуйте ещё раз через минуту.";

/**
 * Запрос к API сайта. С телом — POST, без него — GET. Заголовок
 * X-House-Request сервер требует от всех изменяющих запросов: с чужого сайта
 * его не отправить.
 */
export async function api<T>(path: string, body?: object, signal?: AbortSignal): Promise<T> {
  let response: Response;
  try {
    const timeout = AbortSignal.timeout(20_000);
    response = await fetch(`/api/${path}`, {
      method: body ? "POST" : "GET",
      credentials: "same-origin",
      cache: "no-store",
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
      headers: body ? { "Content-Type": "application/json", "X-House-Request": "1" } : {},
      ...(body ? { body: JSON.stringify(body) } : {}),
    });
  } catch (error) {
    if (signal?.aborted) throw error;
    throw new ApiError(0, "offline", OFFLINE);
  }
  let data: unknown;
  try {
    data = await response.json();
  } catch {
    throw new ApiError(response.status, "unavailable", BROKEN);
  }
  if (!response.ok) {
    const error = (data as { error?: { code?: string; message?: string; details?: Record<string, unknown> } }).error;
    throw new ApiError(response.status, error?.code ?? "unavailable", error?.message ?? BROKEN, error?.details);
  }
  return data as T;
}

/** Превращает любую ошибку в ApiError, чтобы показать её одинаково. */
export function asApiError(error: unknown): ApiError {
  return error instanceof ApiError ? error : new ApiError(0, "unavailable", BROKEN);
}
