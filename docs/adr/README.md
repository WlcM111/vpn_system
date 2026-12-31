# Architecture Decision Records

Each file records one decision: the situation that forced it, the options that
were on the table, what was chosen and what it costs.

Records are immutable. When a decision is revisited, a new record supersedes
the old one rather than editing it — the reasoning that led to the original
choice stays readable.

| # | Decision | Status |
|---|---|---|
| [0001](0001-transactional-outbox.md) | Transactional outbox instead of direct publishing | Accepted |
| [0002](0002-single-agent-per-node.md) | One agent per VPN node, not one per protocol | Accepted |
| [0003](0003-access-revocation-independent-of-billing.md) | Access revocation independent of the billing provider | Accepted |
| [0004](0004-aws-not-in-production.md) | AWS as infrastructure-as-code demonstration, not production hosting | Accepted |
| [0005](0005-platega-second-payment-provider.md) | Platega as a second payment provider inside billing | Accepted |
| [0006](0006-state-based-node-reconcile.md) | Reconcile compares state instead of replaying it | Accepted |
| [0007](0007-website-shares-one-account.md) | The website is a second front end to one account | Accepted, merging superseded by 0009 |
| [0008](0008-devices-are-counted-by-hwid.md) | Devices are counted by the id the app sends, and each has its own keys | Accepted |
| [0009](0009-merging-two-accounts.md) | Two accounts merge when at most one has a paid subscription | Accepted |
| [0010](0010-nodes-may-only-use-their-topics.md) | Nodes may only use their own Kafka topics | Accepted |

Format: [Michael Nygard's template](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions).