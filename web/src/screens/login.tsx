import { useEffect, useId, useState } from "react";
import { Link, useQuery, useRouter } from "../app/router.tsx";
import { useSession } from "../app/session.tsx";
import { House } from "../art/house.tsx";
import { stash } from "../lib/hooks.ts";
import { safeNext } from "../lib/next.ts";
import type { ChallengeKind } from "../lib/types.ts";
import { CodeFlow } from "../ui/code-flow.tsx";
import { Skeleton } from "../ui/controls.tsx";

/** /login — вход и регистрация одним действием: по почте или через Telegram. */
export function Login() {
  const { navigate } = useRouter();
  const { me, refresh } = useSession();
  const trial = useQuery("trial") !== null;
  const next = safeNext(useQuery("next")) ?? (trial ? "/app?trial" : "/app");
  const [kind, setKind] = useState<ChallengeKind>("email");
  const name = useId();

  // Начатый вход через Telegram продолжается с того же места.
  useEffect(() => {
    if (stash.get("code:login:telegram")) setKind("telegram");
  }, []);

  useEffect(() => {
    if (me?.signed_in) navigate(next, { replace: true });
  }, [me, next, navigate]);

  return (
    <main className="login">
      <div className="login-art" aria-hidden="true">
        <House lit={trial ? 7 : 3} days={trial} />
      </div>
      <div className="login-form">
        <h1>{trial ? "7 дней бесплатно" : "Вход"}</h1>
        <p className="lead">
          {trial
            ? "Войдите любым способом\u00a0— пробный период включится сразу. Карта не нужна."
            : "Если аккаунта ещё нет, он создастся сам. Пароль придумывать не нужно."}
        </p>
        {me === undefined ? (
          <Skeleton rows={4} />
        ) : (
          <>
            <fieldset className="switch">
              <legend className="sr-only">Как войти</legend>
              {(["email", "telegram"] as const).map((k) => (
                <label key={k}>
                  <input type="radio" name={name} checked={kind === k} onChange={() => setKind(k)} />
                  <span className="switch-side">{k === "email" ? "По почте" : "Через Telegram"}</span>
                </label>
              ))}
            </fieldset>
            <CodeFlow
              key={kind}
              kind={kind}
              purpose="login"
              referral={stash.get<string>("ref")}
              onDone={async () => {
                await refresh();
                navigate(next, { replace: true });
              }}
            />
          </>
        )}
        <p className="muted small">
          Продолжая, вы принимаете <Link to="/legal/agreement">соглашение</Link> и{" "}
          <Link to="/legal/privacy">политику конфиденциальности</Link>.
        </p>
      </div>
    </main>
  );
}
