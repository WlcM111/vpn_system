# 8. Devices are counted by the id the app sends, and each has its own keys

**Status:** Accepted

## Context

A subscription was one key. Every phone and laptop of a person used it, so the
service could not say how many devices there were, could not show them, and could
not switch one off without cutting the others. The owner asked for a limit of
five, paid places above it, an exact list, and a way to remove any one device.

"Exact" rules out most of what a subscription server can see. An IP address
belongs to a network, a `User-Agent` to an app version, a model name to millions
of phones. Two identical iPhones on one Wi-Fi are indistinguishable by all of
them together.

The client apps do send something better: since 2025 Happ, INCY, v2RayTun and
v2RAGE put a persistent installation id into the `X-HWID` header of every
subscription refresh, precisely for device limits. Streisand does not.

## Decision

**`X-HWID` is the identity, and the only one.** No id — no device: the app gets
an explanation instead of servers, never a guess. The id is stored as SHA-256.
It belongs to the app, not the phone, so a phone with two apps takes two places;
merging them by model would be a guess, and a convenient one to exploit.

**Every device has its own keys.** The feed issues a separate UUID and email per
device and server (`vpn_device_credentials`). A key therefore names a device:
traffic is counted per device, disconnecting one revokes only its keys, and a
key passed to somebody else is visible in the owner's list and can be cut alone.

**Places are rows with a date.** Five are part of any plan. Each place above
that is a row in `subscription_device_places` with its own `paid_until`; the
limit is counted, never stored. An order records which places it pays for and
for how many days, so an old cheap invoice cannot extend a place past what it
was priced for.

**Disconnecting and dropping a place are two operations.** Disconnecting frees
the place and leaves the price; dropping a place lowers the next payment and
leaves access until the paid date. Neither undoes the other.

**One lock.** Every change locks account → subscription row → devices and
places, so two phones racing for the last place are decided one after the other.

**The old shared key gets 30 days.** Apps refresh on their own and move to their
own keys; v2RAGE refreshes only when asked, so nobody is cut off without two
reminders. The shared key does not count against the five: it cannot be counted.

## Alternatives considered

- *Counting source IP addresses on the nodes.* Mobile networks change addresses
  every few minutes and share them between strangers; it would mean both false
  refusals and storing where people connect from, which the service promises not
  to do.
- *Limiting simultaneous connections in Xray.* It limits traffic, not devices,
  and cannot name or remove one.
- *A personal link per device.* Exact, but adding a phone would start with
  creating a link for it, and links are passed on more easily than an id.
- *Keeping the shared key for apps without an id.* That key would be the way
  around the limit.

## Consequences

- The feed is no longer read-only: the first refresh of a new device writes a
  row and waits up to three seconds for the nodes, so the app can connect with
  the keys it has just received.
- Keys on the nodes multiply by the number of devices. A node report is
  compressed and only changed counters are written.
- Streisand is no longer offered to new devices.
- A modified app can send somebody else's id, and a key can be copied out of an
  app by hand. The limit counts devices, not people; it makes sharing visible
  and inconvenient rather than impossible.
- `DEVICE_LIMIT_ENABLED=false` turns the limit off without a deployment.
- The previous version ignores the new tables and keeps issuing the shared key,
  so a rollback leaves everyone connected.
