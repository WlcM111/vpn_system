import type { SiteConfig } from "../lib/types.ts";
import { ButtonOut } from "./controls.tsx";

export function SupportLinks({ support }: { support: SiteConfig["support"] }) {
  return (
    <div className="row support">
      <ButtonOut href={`https://t.me/${support.telegram}`} target="_blank" tone="plain" icon="plane">
        Написать @{support.telegram}
      </ButtonOut>
      <ButtonOut href={`mailto:${support.email}`} tone="plain" icon="mail">
        {support.email}
      </ButtonOut>
    </div>
  );
}
