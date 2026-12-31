# 10. Nodes may only use their own Kafka topics

**Status:** Accepted

## Context

Nodes connect to the broker over the internet with a client certificate. The
broker checked that the certificate was ours and then allowed everything: any
node could read every topic, including the queue of messages to people, publish
to `billing.events` and hand out subscriptions, or delete topics. A node is a
rented server in another country, reachable from the internet and running a
large third-party daemon. Losing one should not mean losing the centre.

## Decision

The broker runs `StandardAuthorizer`. `kafka-init` grants the certificate name
`vpn-node-agent` exactly what the agent does:

| Topic or group | Rights |
|---|---|
| `vpn.commands` | read |
| groups `vpn-node-agent-*` | read |
| `vpn.events` | write |
| `vpn.commands.dlt` | write |

Everything else is denied. Services inside the Docker network use the plaintext
listener, which is not published outside, and stay super users as before.

The authorizer is switched on only when the external listener is TLS **and**
requires client certificates. With any other setup the node has no name, so the
rules would lock the nodes out; `KAFKA_NODE_ACL=false` turns them off.

## Alternatives considered

- *A certificate per node.* Better: a node could then be limited to its own
  commands and its own name in reports. It needs per-node issue, renewal and
  revocation, and re-issuing on every server. It remains the next step.
- *A broker proxy or per-node HTTP API.* A new service on the critical path.

## Consequences

- A stolen node can still read commands for the other nodes and send reports in
  their name, because they share one certificate. It can no longer touch money,
  accounts or messages.
- Denials are written to the broker's log; the rollout script checks them for
  the first minutes after the start.
- Agents reconnect by themselves when the rules are switched on.
