# 9. Two accounts merge when at most one has a paid subscription

**Status:** Accepted. Supersedes the "never merged silently" part of
[ADR 0007](0007-website-shares-one-account.md).

## Context

People start in the bot, later sign up on the site by email, and end up with two
accounts of the same person. ADR 0007 refused to link them if both had rights:
the project had no rule for adding rights up, and inventing one would cost
somebody money. The owner has now set the rule: linking is allowed when at most
one of the two has a paid subscription, and forbidden when both do.

## Decision

**Both identities are proven first.** Merging happens only inside the linking
flow: a session on one side, a one-time code read in the other's mailbox or
chat. A name, an address or an id is never enough.

**Paid** means paid access is running now: a paid term in the grants journal, a
payment received but not applied yet, or a card charged automatically. A grace
period is refused as well — billing is still deciding whether it is paid.

**The paid account stays**; if neither is paid, the one with more time left. The
other keeps its row with `accounts.merged_into`, so old orders, links and
provider callbacks still find their owner.

**What adds up:**

| | Rule |
|---|---|
| Time | free days of the other account are added |
| Trial days | not added if both had a trial: it is one per person |
| Devices | the same `X-HWID` is one device; above the limit, the longest unused lose access |
| Paid places, grants, rewards, invitations | move over; an invitation of one by the other is cancelled |
| Links | both keep working and lead to one subscription |
| Bonus campaigns | one per person: a second one is not granted later |

**One transaction** spends the code, moves the rights and writes the event. The
code is spent if and only if the accounts are linked. `vpn-orchestrator` moves
the keys on `subscription.merged`; the keys themselves do not change, so nobody
is disconnected.

`access_rev` becomes the larger of the two plus one: a command issued for either
old account cannot override the merged one.

## Alternatives considered

- *Merging paid with paid by adding the terms.* The owner said no. Two paid
  subscriptions are two payments with two refund cases.
- *Merging on the owner's request only.* Support would do by hand what the code
  can check better, and people would wait.
- *Deleting the absorbed account.* A provider callback for its order would find
  nobody.

## Consequences

- Refused cases are still recorded in `account_link_conflicts`, with a number
  the person can give to support.
- A merge cannot be undone automatically; `account_merges` stores both sides as
  they were.
- Someone who invited themselves from a second account and then merges the two
  ends with a negative reward balance: the month already given is offset by the
  next real friend.
