import { useState } from "react";
import { useConfig } from "../app/data.tsx";
import { useSignedIn } from "../app/session.tsx";
import type { ChallengeKind, VerifyResult } from "../lib/types.ts";
import { CodeFlow } from "./code-flow.tsx";
import { Button, Dialog, Notice } from "./controls.tsx";
import { SupportLinks } from "./support.tsx";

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
    setStep("link");
    setResult(null);
    onClose();
  };
  const done = async (r: VerifyResult) => {
    await refresh();
    if (r.link === "conflict" || r.link === "occupied") {
      setResult(r);
      return;
    }
    close();
    onLinked?.();
  };

  return (
    <Dialog title={step === "confirm" ? "Подтвердите, что это вы" : `Привязать ${what}`} open={open} onClose={close}>
      {result ? (
        <>
          <Notice
            tone="error"
            title={
              result.link === "conflict" ? "У вас два аккаунта с доступом" : `К аккаунту уже привязан другой ${what}`
            }
          >
            {result.link === "conflict"
              ? `Мы ничего не изменили: подписка и история каждого аккаунта на месте. Объединить их поможет поддержка\u00a0— назовите номер обращения ${result.conflict_id}.`
              : "Мы ничего не изменили. Если нужно сменить способ входа, напишите в поддержку."}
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
              ? "После привязки по почте можно будет входить в этот же аккаунт. Подписка и история останутся прежними."
              : "После привязки этот аккаунт откроется и в боте. Подписка и история останутся прежними."}
          </p>
          <CodeFlow key="link" kind={kind} purpose="link" onDone={done} onConfirmRequired={() => setStep("confirm")} />
        </>
      )}
    </Dialog>
  );
}
