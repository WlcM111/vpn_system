# House VPN Platform

[![CI](https://github.com/WlcM111/vpn_system/actions/workflows/ci.yml/badge.svg)](https://github.com/WlcM111/vpn_system/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/go-1.26-00ADD8?logo=go)](https://go.dev/)
[![PostgreSQL](https://img.shields.io/badge/postgres-16-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Kafka](https://img.shields.io/badge/kafka-3.9-231F20?logo=apachekafka)](https://kafka.apache.org/)

Event-driven VPN subscription platform: seven Go microservices, Kafka messaging
with transactional outbox, PostgreSQL, and two front ends to one account — a
Telegram bot and a website.

**Running in production** with paying customers, automated subscription
lifecycle and self-registering VPN nodes.

---

## What it does

Users subscribe in a Telegram bot or on the website and get a subscription link
that their VPN client refreshes automatically. The bot takes payments through
Platega (recommended) and YooKassa, the website through Platega only. Signing up
needs an email address or Telegram; both can be linked to one account, and the
subscription, payments and referrals are the same wherever the user looks.
Access is granted, renewed and revoked without manual intervention. Five devices
are part of any plan and more can be added; every device has keys of its own and
can be switched off alone. VPN nodes register themselves and are load-balanced
by country.

## Architecture

```mermaid
graph TB
    U[Telegram user] --> BOT[tg-bot-gateway]
    B[Browser] --> WEB[web-gateway]
    WEB -->|sign-in codes| MAIL[smtp.bz]

    BOT -->|commands| K{{Kafka}}
    WEB -->|commands| K
    K --> SUB[user-subscription]
    K --> BIL[billing]
    K --> CRY[crypto-billing]
    K --> ORC[vpn-orchestrator]

    SUB -->|events| K
    BIL -->|events| K
    ORC -->|node commands| K

    K --> AGENT[vpn-node-agent]
    AGENT -->|gRPC| XRAY[Xray]

    PL[Platega] -.callback.-> BIL
    YK[YooKassa] -.webhook.-> BIL
    CB[CryptoBot] -.webhook.-> CRY

    WEB --- PG[(PostgreSQL)]
    BOT --- PG
    SUB --- PG
    BIL --- PG
    CRY --- PG
    ORC --- PG

    CLIENT[VPN client] -->|subscription feed| ORC
```

### Services

| Service | Responsibility |
|---|---|
| `tg-bot-gateway` | Telegram UI. Holds no business logic — publishes commands, renders notifications |
| `web-gateway` | The website: pages, browser API, sign-in by email or Telegram. Holds no business logic either — publishes the same commands. See [docs/site.md](docs/site.md) |
| `user-subscription` | Source of truth for accounts and subscription state: trial, active, grace, expired. Schedules the connection help and trial tips |
| `billing` | One-off payments via Platega (method 1, recommended) and YooKassa (method 2, bot only): checkout, status reconciliation, grace period, refunds. See [Platega](docs/payments-platega.md) and [YooKassa](docs/payments-yookassa.md) |
| `crypto-billing` | Cryptocurrency payments via CryptoBot (USDT, TON, BTC, ETH). Implemented and deployed; the payment option is currently hidden in the bot UI |
| `vpn-orchestrator` | Node pool, load balancing, credential issuance, subscription feed |
| `vpn-node-agent` | Runs on each VPN node, manages Xray users over gRPC, reports traffic. Lives in a [separate repository](https://github.com/WlcM111/vpn_node_agent) |

### Delivery guarantees

Services never call each other directly — everything goes through Kafka.

**Transactional outbox.** Business data and the events it produces are written
in one transaction; a background worker publishes them afterwards. An event
can never describe a state that was not persisted.

**Idempotent consumers.** Every message is recorded in an inbox table inside
the transaction that applies its side effect, so redelivery is a no-op.

**Ordered per key.** Events sharing a message key are published in order; if
one fails, later events with that key wait rather than overtaking it.

**Dead letters.** A message that fails 20 times is moved aside for manual
inspection instead of blocking the queue. An outage does not count: while
PostgreSQL or Kafka is down, work waits for as long as it takes. So does a button
pressed in the bot or on the website during an outage.

The outbox implementation is published as a standalone library:
[**pgoutbox**](https://github.com/WlcM111/pgoutbox).

### Subscription lifecycle

Access is revoked independently of the payment provider. A sweep worker scans
for expired subscriptions and publishes a suspension event; the orchestrator
then removes the user's credentials from every node.

Auto-renewing subscriptions get a longer margin, because billing owns them
during its retry and grace window — the sweep acts as a safety net rather than
a competing mechanism.

A reconcile pass compares what every node reports with what users are entitled
to and sends commands only where they differ: a key the node lost is restored, a
key without access behind it is revoked — even on a node that has already been
removed from service ([ADR 0006](docs/adr/0006-state-based-node-reconcile.md)).

### VPN transport layer

Every node offers three transports simultaneously, so blocking one does not
cut the user off; a node may additionally sit behind a CDN:

| Transport | Purpose |
|---|---|
| VLESS + Reality (TCP) | primary; SNI is the node's own domain, probes see the node's real site |
| VLESS over XHTTP + TLS | the node's own domain and certificate on 443, through nginx |
| Hysteria2 (QUIC/UDP) | best for gaming and calls — no TCP-over-TCP head-of-line blocking |
| VLESS over XHTTP via CDN | only on nodes with a CDN endpoint; survives direct-connection blocking |

Which transports a node offers is defined only by its endpoint rows in the
database (`vpn_reality_endpoints`, `vpn_xhttp_endpoints`,
`vpn_hysteria_endpoints`, `vpn_cdn_endpoints`); the code has no built-in list
of transports or inbound tags. Feed order per node: Reality → XHTTP →
Hysteria2 → CDN.

Split routing rules travel with the subscription, so domestic traffic bypasses
the tunnel automatically. Rules are compiled per client family: Xray-based
clients receive one format, Happ-based clients another. The Happ format is
currently switched off in the manifest (`"happ_profile": false`), so today the
rules reach v2RayTun only.

## Tech stack

Go 1.26 · PostgreSQL 16 · Apache Kafka 3.9 (KRaft) · Redis 7 · Docker Compose ·
React 19 · TypeScript · Vite · Playwright · Prometheus · Grafana · Terraform ·
GitHub Actions · Xray-core · Hysteria2

## Project scale

| | |
|---|---|
| Go source | 42 500+ lines across 187 files |
| Go test code | 24 700+ lines across 100 files |
| Website | 8 500+ lines of TypeScript and CSS, 5 500+ lines of browser tests |
| Services | 7 |
| Kafka topics | 16 including dead-letter topics |
| Database migrations | 69 |
| Prometheus metrics | 62 |

## Getting started

```bash
git clone https://github.com/WlcM111/vpn_system.git
cd vpn_system
cp deploy/.env.example .env    # fill in the values marked REQUIRED
docker compose --env-file .env -f deploy/docker-compose.dev.yml up -d --build
```

Grafana is available on `localhost:3000`, the subscription feed on
`localhost:8084/sub/{token}`, the website on `localhost:8088`. Session cookies
are HTTPS-only, so to sign in locally use the end-to-end stand (`make e2e-up`,
https://localhost:58443). `web-gateway` refuses to start without its settings —
fill in the Website section of `.env` or run `scripts/setup_web_env.sh`; the
other services do not depend on it.

## Testing

```bash
make test              # unit tests
make test-race         # with the race detector
make test-integration  # against a real PostgreSQL via testcontainers
make e2e               # full stack: payment webhook to subscription feed
make web-check         # website: types, linter, unit tests, production build
make e2e-web           # website in Chromium, WebKit and Firefox on the running stand
make cover             # coverage report
```

**Unit tests** cover the pure logic: node allocation and load balancing,
currency conversion, retry scheduling, subscription link generation for all
four transports, routing rule compilation and the rate limiter.

**Integration tests** run against a real PostgreSQL started by
[testcontainers](https://golang.testcontainers.org/) and verify the guarantees
only a database can provide: transactional atomicity between business data and
outbox events, `FOR UPDATE SKIP LOCKED` under concurrent workers, and inbox
idempotency across redelivery.

**The end-to-end suite** brings up the full stack — Kafka, PostgreSQL, Redis
and the services — publishes a checkout command, delivers a payment webhook,
and asserts that the subscription feed ends up serving a working configuration.
The payment providers, Telegram and smtp.bz are replaced by a stub; everything
else is real.

**The browser suite** drives the website on the same stand: whole journeys
(sign-up, linking, trial, payment, connection) against the real services, and
every screen and state for layout, accessibility, keyboard, clicks and pixel
comparison. See [docs/site.md](docs/site.md#разработка).

Coverage of the packages that carry logic:

| Package | Unit tests | With the integration suite |
|---|---|---|
| `internal/common/ratelimit` | 100.0% | 100.0% |
| `internal/billing/platega` | 94.7% | 94.7% |
| `internal/clients` | 94.3% | 94.3% |
| `internal/webauth` | 20.8% | 86.2% |
| `internal/web_gateway` | 12.1% | 82.4% |
| `internal/accounts` | 17.1% | 71.6% |
| `internal/vpn_orchestrator` | 29.2% | 65.1% |
| `internal/billing` | 9.2% | 54.7% |
| `internal/user_subscription` | 6.3% | 52.6% |
| `internal/tg_bot_gateway` | 26.2% | 42.9% |
| `internal/nudges` | 42.1% | 42.1% |
| `internal/promo` | 34.0% | 34.0% |
| `internal/crypto_billing` | 7.0% | 7.0% |

The packages that move money and access are dominated by database access, so
integration tests cover them better than unit tests do. The queries of `promo`
are exercised by the tests of `user_subscription` and `web_gateway`, which its
own number does not count. `crypto_billing` is the one that still relies on unit
tests alone; raising its number is the next step rather than a finished one.

## Quality gates

Every push runs linting (`gofmt`, `go vet`, `golangci-lint` with `gosec`,
`errcheck`, `errorlint` and others), a build of all services, unit tests with
the race detector, integration tests against a real database, and a
vulnerability scan with `govulncheck`. A separate weekly workflow re-runs the
vulnerability scan so newly disclosed issues surface before they block a push.

## Architecture decisions

Non-obvious choices are recorded in [`docs/adr/`](docs/adr/) — the situation
that forced each decision, the options considered, and what it costs:

- [Transactional outbox instead of direct publishing](docs/adr/0001-transactional-outbox.md)
- [One agent per VPN node, not one per protocol](docs/adr/0002-single-agent-per-node.md)
- [Access revocation independent of the billing provider](docs/adr/0003-access-revocation-independent-of-billing.md)
- [AWS as an infrastructure-as-code demonstration, not production hosting](docs/adr/0004-aws-not-in-production.md)
- [Platega as a second payment provider inside billing](docs/adr/0005-platega-second-payment-provider.md)
- [Reconcile compares state instead of replaying it](docs/adr/0006-state-based-node-reconcile.md)
- [The website is a second front end to one account](docs/adr/0007-website-shares-one-account.md)
- [Devices are counted by the id the app sends, and each has its own keys](docs/adr/0008-devices-are-counted-by-hwid.md)
- [Two accounts merge when at most one has a paid subscription](docs/adr/0009-merging-two-accounts.md)
- [Nodes may only use their own Kafka topics](docs/adr/0010-nodes-may-only-use-their-topics.md)

## Infrastructure

`deploy/terraform/` provisions a VPN node on AWS: EC2 on ARM, Elastic IP,
security group, and an IAM role scoped to that node's parameters in SSM
Parameter Store, so no credentials live in the repository. IMDSv2 is enforced.
The node installs Docker and Xray on first boot and registers itself with the
orchestrator through heartbeat.

Cost analysis is in [`docs/aws-cost.md`](docs/aws-cost.md) — including why
production runs elsewhere.

## Observability

Prometheus scrapes every service; Grafana dashboards cover subscription
lifecycle, node health, payment flow and consumer lag. Health endpoints
(`/healthz`, `/readyz`) back the container health checks.

## Operations

- [Website](docs/site.md): settings, deployment, checks, rollback, what to look at
  when something is wrong.
- [Devices](docs/devices.md): the limit, paid places, how a device is recognised,
  moving from the shared key (`scripts/devices.sh`).
- [Traffic sources](docs/sources.md): where every user came from, tagged links
  and the report (`scripts/sources.sh`).
- [Payments through Platega](docs/payments-platega.md): order statuses,
  reconciliation, orders that need a human decision.
- [Payments through YooKassa](docs/payments-yookassa.md): the switch, webhooks,
  reconciliation.
- [Client applications](docs/clients.md): download links, import schemes and
  when they were last checked.
- [Connection help and trial tips](docs/user-messages.md): when the bot writes,
  to whom, and how a message is never sent twice.
- [Purchase bonus](docs/purchase-bonus.md): extra days on top of a paid plan,
  set per plan and switched on and off by the owner
  (`scripts/purchase_bonus.sh`).
- [Broadcast](docs/broadcast.md): one bot message to every user, resumable and
  never sent twice (`scripts/broadcast.sh`).
- [Bonus campaigns](docs/bonus-campaign.md): grant free days to users whose
  access recently ended and send them a bot message — once per user, only to
  them (`scripts/bonus_campaign.sh`).

## License

Proprietary. The outbox implementation is available separately under MIT as
[pgoutbox](https://github.com/WlcM111/pgoutbox).