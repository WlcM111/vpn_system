import { useState } from "react";
import { useConfig } from "../app/data.tsx";
import { Link } from "../app/router.tsx";
import { useSignedIn } from "../app/session.tsx";
import { date, days } from "../lib/format.ts";
import type { ChallengeKind, VerifyResult } from "../lib/types.ts";
import { CodeFlow } from "./code-flow.tsx";
import { Button, Dialog, Notice } from "./controls.tsx";
import { SupportLinks } from "./support.tsx";

/** Почему два аккаунта не объединились и что с этим делать. */
const refusals: Record<string, { title: string; text: string }> = {
  both_paid: {
    title: "Платная подписка действует у обоих аккаунтов",
    text: "Такие аккаунты объединить нельзя, поэтому мы ничего не изменили: подписка и история каждого на месте. Когда одна из подписок закончится, повторите привязку\u00a0— и они объединятся.",
  },
  grace: {
    title: "У одного из аккаунтов не прошло продление",
    text: "Мы ничего не изменили. Оплатите ту подписку или дождитесь, пока она закончится, и повторите привязку.",
  },
  other_login: {
    title: "Это уже полноценный аккаунт",
    text: "К нему привязаны и почта, и Telegram, поэтому объединить его с этим нельзя. Мы ничего не изменили. Чтобы пользоваться им, выйдите отсюда и войдите в него.",
  },
};

/** Итог объединения: что сложилось, а что нет. */
function MergeDone({ merge, onClose }: { merge: NonNullable<VerifyResult["merge"]>; onClose: () => void }) {
  return (
    <>
      <Notice tone="good" title="Аккаунты объединены">
        {merge.until ? `Доступ действует до ${date(merge.until)}.` : "Теперь у вас один аккаунт."}
        {merge.added_days > 0 && ` К сроку прибавлено ${days(merge.added_days)}.`}
      </Notice>
      {merge.trial_dropped && (
        <p>Дни второго пробного периода не прибавились: он даётся один раз, сколько бы ни было аккаунтов.</p>
      )}
      {merge.displaced && merge.displaced.length > 0 && (
        <p>
          Не хватило мест: {merge.displaced.join("; ")}. В разделе <Link to="/app/devices">«Устройства»</Link> можно
          добавить место или убрать другое устройство.
        </p>
      )}
      {merge.refresh && <p>Откройте приложение на каждом своём устройстве и обновите в нём подписку House VPN.</p>}
      <Button onClick={onClose}>Понятно</Button>
    </>
  );
}

/**
 * Привязка второго способа входа. Если последнее подтверждение было давно,
 * сначала просит код по уже привязанному способу, а затем продолжает сама.
 */
export function LinkIdentity({
  kind,
  open,
  onClose,
  onLinked,
}: {
  kind: ChallengeKind;
  open: boolean;
  onClose: () => void;
  onLinked?: () => void;
}) {
  const { account, refresh } = useSignedIn();
  const { support } = useConfig();
  const [step, setStep] = useState<"link" | "confirm">("link");
  const [result, setResult] = useState<VerifyResult | null>(null);
  const known: ChallengeKind = kind === "email" ? "telegram" : "email";
  const what = kind === "email" ? "почту" : "Telegram";

  const close = () => {
    const merged = result?.link === "merged";
    setStep("link");
    setResult(null);
    onClose();
    if (merged) onLinked?.();
  };
  const done = async (r: VerifyResult) => {
    await refresh();
    if (r.link === "conflict" || r.link === "occupied" || r.merge) {
      setResult(r);
      return;
    }
    close();
    onLinked?.();
  };
  const problem = result && !result.merge ? refusals[result.link === "conflict" ? (result.reason ?? "") : ""] : null;

  return (
    <Dialog title={step === "confirm" ? "Подтвердите, что это вы" : `Привязать ${what}`} open={open} onClose={close}>
      {result?.merge ? (
        <MergeDone merge={result.merge} onClose={close} />
      ) : result ? (
        <>
          <Notice tone="error" title={problem?.title ?? `К аккаунту уже привязан другой ${what}`}>
            {problem?.text ?? "Мы ничего не изменили. Если нужно сменить способ входа, напишите в поддержку."}
            {result.conflict_id && ` Номер обращения: ${result.conflict_id}.`}
          </Notice>
          <SupportLinks support={support} />
          <Button tone="quiet" onClick={close}>
            Закрыть
          </Button>
        </>
      ) : step === "confirm" ? (
        <>
          <p>С последнего входа прошло время. Введите код, и мы вернёмся к привязке.</p>
          <CodeFlow
            key="confirm"
            kind={known}
            purpose="reauth"
            knownEmail={account.email}
            onDone={async () => {
              await refresh();
              setStep("link");
            }}
          />
        </>
      ) : (
        <>
          <p>
            {kind === "email"
              ? "После привязки по почте можно будет входить в этот же аккаунт."
              : "После привязки этот аккаунт откроется и в боте."}{" "}
            Подписка и история останутся прежними.
          </p>
          <p className="muted">
            {kind === "email" ? "На эту почту" : "В боте"} у вас уже есть другой аккаунт? Они объединятся навсегда:
            сложатся дни, устройства, история и друзья. Нельзя объединить только два аккаунта, если платная подписка
            действует у&nbsp;обоих.
          </p>
          <CodeFlow key="link" kind={kind} purpose="link" onDone={done} onConfirmRequired={() => setStep("confirm")} />
        </>
      )}
    </Dialog>
  );
}
