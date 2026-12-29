/** Готовит стенд: ждёт сервисы и регистрирует узел, с которого выдаётся доступ. */
import { ORCHESTRATOR, STUB, until } from "./stand.ts";

const auth = `Basic ${Buffer.from("admin:e2e-admin-pass").toString("base64")}`;

async function admin(path: string, body: object): Promise<void> {
  const r = await fetch(`${ORCHESTRATOR}/admin/${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: auth },
    body: JSON.stringify(body),
  });
  if (!r.ok) throw new Error(`${path}: ${r.status} ${await r.text()}`);
}

export default async function setup(): Promise<void> {
  for (const url of [`${STUB}/healthz`, `${ORCHESTRATOR}/readyz`]) {
    await until(url, async () => {
      try {
        return (await fetch(url)).ok;
      } catch {
        return false;
      }
    });
  }
  const server_key = "e2e-node-1";
  await admin("nodes", {
    server_key,
    node_id: server_key,
    country_code: "RO",
    title: "E2E Node",
    public_host: "e2e.example.com",
    port: 443,
    transport: "tcp",
    security: "tls",
    default_inbound_tag: "vless-reality-in",
    max_users: 100_000,
    weight: 100,
    enabled: true,
  });
  await admin("reality-endpoints", {
    reality_key: `${server_key}-reality`,
    server_key,
    inbound_tag: "vless-reality-in",
    address: "203.0.113.10",
    port: 8443,
    server_name: "e2e.example.com",
    public_key: "jRA-Xa2PpClAao72QVjB6uMfkMH7eqEC-IUYZxbPIGQ",
    short_id: "822caab7427c9122",
    flow: "xtls-rprx-vision",
    remarks: "E2E Reality",
  });
  await admin("pool-items", {
    item_key: `${server_key}-main`,
    server_key,
    country_code: "RO",
    title: "E2E Romania",
    inbound_tag: "vless-reality-in",
    enabled: true,
    sort_order: 10,
  });
}
