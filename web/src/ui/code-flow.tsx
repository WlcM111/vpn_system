import { type FormEvent, type ReactNode, useCallback, useEffect, useRef, useState } from "react";
import { useConfig } from "../app/data.tsx";
import { ApiError, api, asApiError } from "../lib/api.ts";
import { clock } from "../lib/format.ts";
import { stash, useAction, useCountdown, usePolling } from "../lib/hooks.ts";
import type { Challenge, ChallengeKind, Purpose, VerifyResult } from "../lib/types.ts";
import { Button, ButtonOut, Field, More, Notice, Qr } from "./controls.tsx";

/**
 * Подтверждение кодом: почта или бот Telegram. Один и тот же обмен для входа,
 * привязки и повторного подтверждения.
 *
 * Начатый запрос хранится в sessionStorage: на телефоне переход в Telegram
 * нередко выгружает вкладку, и после возвращения шаг должен остаться прежним.
 * Кода в хранилище нет.
 */
interface Props {
  kind: ChallengeKind;
  purpose: Purpose;
  /** Почта для повторного подтверждения — показать, куда придёт код. */
  knownEmail?: string | undefined;
  /** Код пригласившего: уходит при создании аккаунта. */
  referral?: string | null;
  onDone: (result: VerifyResult) => void | Promise<void>;
  /** Сервер просит сначала подтвердить себя. */
  onConfirmRequired?: () => void;
}

interface Saved {
  challenge: Challenge;
  until: number;
}

export function CodeFlow(props: Props) {
  const { kind, purpose } = props;
  const slot = `code:${purpose}:${kind}`;
  const [challenge, setChallenge] = useState<Challenge | null>(null);
  const [value, setValue] = useState("");

  const keep = useCallback(
    (next: Challenge | null) => {
      setChallenge(next);
      stash.set(slot, next && ({ challenge: next, until: Date.now() + next.expires_in * 1000 } satisfies Saved));
    },
    [slot],
  );

  useEffect(() => {
    const saved = stash.get<Saved>(slot);
    if (!saved || saved.until < Date.now()) return;
    const stop = new AbortController();
    api<Challenge>(`auth/challenge/${saved.challenge.id}`, undefined, stop.signal).then(
      (fresh) => setChallenge({ ...saved.challenge, ...fresh }),
      () => {
        if (!stop.signal.aborted) stash.set(slot, null);
      },
    );
    return () => stop.abort();
  }, [slot]);

  if (challenge) {
    return (
      <CodeStep
        {...props}
        challenge={challenge}
        update={keep}
        restart={() => {
          void api("auth/cancel", { challenge: challenge.id }).catch(() => undefined);
          keep(null);
        }}
      />
    );
  }
  return <StartStep {...props} value={value} setValue={setValue} started={keep} />;
}

const startPath: Record<Purpose, Record<ChallengeKind, string>> = {
  login: { email: "auth/email/start", telegram: "auth/telegram/start" },
  link: { email: "link/email/start", telegram: "link/telegram/start" },
  reauth: { email: "reauth/start", telegram: "reauth/start" },
};

function StartStep({
  kind,
  purpose,
  knownEmail,
  value,
  setValue,
  started,
  onConfirmRequired,
}: Props & { value: string; setValue: (v: string) => void; started: (c: Challenge) => void }) {
  const { bot } = useConfig();
  const { act, busy, error } = useAction(async () => {
    const body = purpose === "reauth" ? { kind } : kind === "email" ? { email: value } : { username: value };
    try {
      started(await api<Challenge>(startPath[purpose][kind], body));
    } catch (e) {
      if (asApiError(e).code === "confirm_required" && onConfirmRequired) onConfirmRequired();
      else throw e;
    }
  });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    void act();
  };
  const fieldError = error && ["invalid_email", "invalid_username"].includes(error.code) ? error.message : undefined;
  return (
    <form className="code-flow" onSubmit={submit} noValidate>
      {purpose !== "reauth" && kind === "email" && (
        <Field
          label="Почта"
          type="email"
          name="email"
          autoComplete="email"
          inputMode="email"
          autoCapitalize="none"
          spellCheck={false}
          placeholder="name@example.com"
          value={value}
          onChange={(e) => setValue(e.target.value)}
          error={fieldError}
        />
      )}
      {purpose !== "reauth" && kind === "telegram" && (
        <Field
          label="Имя в Telegram"
          name="username"
          autoComplete="username"
          autoCapitalize="none"
          spellCheck={false}
          placeholder="@username"
          value={value}
          onChange={(e) => setValue(e.target.value)}
          error={fieldError}
          hint={`Код сразу придёт в чат с ботом @${bot}. Если имени в Telegram нет, оставьте поле пустым.`}
        />
      )}
      {purpose === "reauth" && kind === "email" && <p>Отправим код на {knownEmail}.</p>}
      {purpose === "reauth" && kind === "telegram" && <p>Отправим код в ваш Telegram, в чат с ботом @{bot}.</p>}
      {error && !fieldError && <Notice tone="error">{error.message}</Notice>}
      <Button type="submit" busy={busy} wide>
        {kind === "email" ? "Получить код" : "Получить код в Telegram"}
      </Button>
    </form>
  );
}

function CodeStep({
  kind,
  purpose,
  referral,
  challenge,
  update,
  restart,
  onDone,
}: Props & { challenge: Challenge; update: (c: Challenge | null) => void; restart: () => void }) {
  const { bot } = useConfig();
  const [code, setCode] = useState("");
  const field = useRef<HTMLInputElement>(null);
  const waitingBot = kind === "telegram" && !challenge.code_sent;
  const direct = challenge.direct === true;

  const verify = useAction(async (entered: string) => {
    try {
      const result = await api<VerifyResult>("auth/verify", {
        challenge: challenge.id,
        code: entered,
        ...(purpose === "login" && referral ? { ref: referral } : {}),
      });
      stash.set(`code:${purpose}:${kind}`, null);
      await onDone(result);
    } catch (e) {
      const failure = asApiError(e);
      if (failure.code === "wrong_code") {
        setCode("");
        field.current?.focus();
        const left = failure.details.attempts_left;
        throw new ApiError(
          failure.status,
          failure.code,
          typeof left === "number"
            ? `Код не подошёл. Осталось попыток: ${left}.`
            : "Код состоит из шести цифр. Проверьте, что ввели его целиком.",
        );
      }
      throw failure;
    }
  });

  const resend = useAction(async () => {
    update({ ...challenge, ...(await api<Challenge>("auth/resend", { challenge: challenge.id })) });
    verify.setError(null);
    setCode("");
    field.current?.focus();
  });

  usePolling(
    async () => {
      const fresh = await api<Challenge>(`auth/challenge/${challenge.id}`);
      if (!fresh.code_sent) return false;
      update({ ...challenge, ...fresh });
      return true;
    },
    2000,
    waitingBot,
  );

  const wait = useCountdown(challenge.resend_in, `${challenge.id}:${challenge.resend_in}:${resend.busy}`);
  const life = useCountdown(challenge.expires_in, `${challenge.id}:${challenge.expires_in}:${challenge.code_sent}`);
  const over = life === 0 || ["challenge_gone", "no_attempts"].includes(verify.error?.code ?? "");

  const change = (text: string) => {
    const digits = text.replace(/\D/g, "").slice(0, 6);
    setCode(digits);
    if (digits.length === 6 && digits !== code) void verify.act(digits);
  };
  const submit = (event: FormEvent) => {
    event.preventDefault();
    void verify.act(code);
  };

  if (over) {
    return (
      <Notice
        tone="error"
        title={verify.error?.code === "no_attempts" ? "Попытки закончились" : "Код больше не действует"}
        action={<Button onClick={restart}>Получить новый код</Button>}
      >
        {verify.error?.code === "challenge_gone" ? verify.error.message : "Это защита от подбора. Запросите новый код."}
      </Notice>
    );
  }

  return (
    <form className="code-flow" onSubmit={submit} noValidate>
      {kind === "email" ? (
        <p>
          Код отправлен на <b className="break">{challenge.email}</b>. Если письма нет, проверьте папку «Спам».
        </p>
      ) : direct ? (
        <p>
          Код придёт в Telegram
          {challenge.username && (
            <>
              {" "}
              <b className="break">@{challenge.username}</b>
            </>
          )}
          , в чат с ботом <b className="break">@{bot}</b>. Обычно это занимает несколько секунд.
        </p>
      ) : (
        <TelegramSteps challenge={challenge} bot={bot} />
      )}
      <Field
        label="Код из шести цифр"
        className="field-code"
        ref={field}
        name="code"
        inputMode="numeric"
        autoComplete="one-time-code"
        placeholder="000000"
        autoFocus={kind === "email" || direct}
        value={code}
        onChange={(e) => change(e.target.value)}
        error={verify.error?.code === "wrong_code" ? verify.error.message : undefined}
      />
      {verify.error && verify.error.code !== "wrong_code" && <Notice tone="error">{verify.error.message}</Notice>}
      {resend.error && <Notice tone="error">{resend.error.message}</Notice>}
      <Button type="submit" tone={waitingBot ? "plain" : "main"} busy={verify.busy} wide>
        {purpose === "login" ? "Войти" : purpose === "link" ? "Привязать" : "Подтвердить"}
      </Button>
      <div className="code-more">
        {(kind === "email" || direct) && (
          <Button tone="quiet" busy={resend.busy} disabled={wait > 0} onClick={() => void resend.act()}>
            {wait > 0 ? `Отправить ещё раз через ${clock(wait)}` : "Отправить ещё раз"}
          </Button>
        )}
        <Button tone="quiet" onClick={restart}>
          {purpose === "reauth" || (kind === "telegram" && !direct)
            ? "Начать заново"
            : kind === "email"
              ? "Изменить почту"
              : "Изменить имя"}
        </Button>
      </div>
      {direct && challenge.bot_url && <NoMessage challenge={challenge} />}
    </form>
  );
}

/**
 * Код отправлен по имени, но мог и не дойти: первым написать незнакомому
 * человеку Telegram боту не разрешает, а остановленному — тоже. Дошло ли
 * сообщение, сервер не говорит, поэтому запасной путь показан всегда.
 */
function NoMessage({ challenge }: { challenge: Challenge }): ReactNode {
  return (
    <div className="no-message">
      <p>
        <b>Сообщения нет?</b> {challenge.username && "Проверьте имя. "}Если вы ещё не пользовались ботом или остановили
        его, откройте его и нажмите «Запустить» (Start)&nbsp;— код придёт сразу.
      </p>
      <BotLink challenge={challenge} tone="plain" />
    </div>
  );
}

function TelegramSteps({ challenge, bot }: { challenge: Challenge; bot: string }): ReactNode {
  if (challenge.code_sent) {
    return (
      <Notice tone="good" title="Бот прислал код в Telegram">
        Введите его здесь. Код действует 10 минут.
      </Notice>
    );
  }
  return (
    <div className="telegram-steps">
      <p>
        Откройте бота <b>@{bot}</b> и нажмите «Запустить» (Start). Он пришлёт код&nbsp;— введите его ниже, в этом же
        браузере.
      </p>
      <BotLink challenge={challenge} tone="main" />
    </div>
  );
}

function BotLink({ challenge, tone }: { challenge: Challenge; tone: "main" | "plain" }): ReactNode {
  return (
    <>
      {challenge.bot_url && (
        <ButtonOut href={challenge.bot_url} target="_blank" icon="plane" tone={tone} wide>
          Открыть бота
        </ButtonOut>
      )}
      {challenge.bot_qr && (
        <More label="Telegram на другом устройстве">
          <div className="qr-row">
            <Qr rows={challenge.bot_qr} label="QR-код со ссылкой на бота" />
            <p>Наведите камеру телефона на код: откроется бот. Код из сообщения введите здесь.</p>
          </div>
        </More>
      )}
    </>
  );
}
