# 6. Reconcile compares state instead of replaying it

**Status:** Accepted. Refines [0003](0003-access-revocation-independent-of-billing.md).

## Context

The reconcile worker re-sent `vpn.node_sync_user` for every user to every node
every 10 minutes, on the assumption that the agent ignores a command whose
`access_rev` it has already applied. It does not: the agent skips only commands
with a *lower* revision. An equal revision is applied in full — the user is
removed from and re-added to every Xray inbound, and `state.json` is rewritten
twice.

The cost per command grows with the number of users on the node, so the cost of
a pass grows quadratically. At 442 users production was sending about 110 000
commands a day, and it showed:

- commands are processed in order, so a revoke or a new user's key waited
  behind the backlog: usually 3–6 minutes, up to 8;
- a node that lost its connection to Kafka came back to thousands of identical
  commands. In November access that had ended stayed usable for up to four and a
  half days because its revoke was at the end of such a queue;
- `event_outbox`, `processed_messages` and `vpn_node_sync_results` grew to
  3.3 GB, and nightly backups followed.

Two gaps in revocation surfaced in the same investigation. The lazy expiry path
still closed subscriptions without publishing an event whenever a user pressed a
button between expiry and the sweep. And nothing removed keys the centre no
longer knew about: deleting a server deletes its credentials, but its agent kept
serving 52 users whose access nobody would have been able to revoke.

## Decision

**Reconcile sends a command only where state differs.** Each credential stores a
fingerprint of the profiles last sent to the node (`desired_hash`) and when they
were sent (`last_sent_at`). A pass computes the desired profiles with the same
code that builds commands for subscription events and sends one if:

| Reason | Condition |
|---|---|
| `credentials`, `changed` | the credential is missing or its fingerprint or revision differs |
| `unconfirmed` | the node is online but has not confirmed the last command for 5 minutes |
| `missing` | the node confirmed the key, but its own key list does not contain it |
| `node_lost` | the node reports fewer profiles than it has confirmed (reinstalled, or lost an inbound) |
| `refresh` | nothing differs, but the credential has not been refreshed for a day |

Commands are never repeated to an offline node: what was sent is waiting for it
in Kafka.

**Reconcile also looks for access that should not exist.** Agents already report
every enabled key once a minute; the pass compares those lists with granted
access. Keys of users without a subscription, of users unknown to the centre and
of any user on a node that is no longer in `vpn_servers` are revoked after two
consecutive passes. If more than a tenth of a node's keys look unknown, nothing
is revoked: that is an incomplete database, not forgotten keys.

**Only the sweep and billing close a subscription.** Reading the state shows a
lapsed subscription as expired but does not write it, so closing without an
event is no longer possible.

## Alternatives considered

**Make the agent ignore equal revisions.** Rejected as the primary fix. It
removes most of the cost but not the queue, the database growth or the backlog
after an outage, and it would break recovery: re-sending the same revision is
how a node that lost its state gets its users back.

**Compare in memory and re-send everything on start.** Rejected. Every restart
of the orchestrator would replay the whole state, which is the behaviour being
removed.

**Ask the node for its full state.** Not needed. The heartbeat carries the
number of applied profiles and the traffic report carries the key list; together
they reveal every divergence seen in production without a new protocol.

## Consequences

**Gained.** An idle pass sends nothing. Revokes and new keys no longer wait
behind a queue, and an outage no longer produces one. Access that outlives its
subscription is detected from the node's side, not only from the centre's, and
is visible on the dashboard and in alerts (`SubscriptionsNotClosed`,
`NodeKeysWithoutAccess`, `NodeKeysMissing`).

**Paid.** The centre now has to know what it last sent, so the fingerprint must
change whenever the content of a command does. Both paths build commands through
`buildNodeTargets` for that reason. A divergence that neither report reveals —
for example, a key with the right owner but a wrong UUID — is repaired only by
the daily refresh rather than within 10 minutes. A node that is missing an
inbound cannot apply its users however often they are sent, so they are retried
an hour later and then every two hours, not on every pass.
