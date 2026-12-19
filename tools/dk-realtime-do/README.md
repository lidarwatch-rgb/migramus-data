# dk-realtime-do — Danish realtime (SIRI-ET) receiver for Reskoll

A standalone Cloudflare Worker + Durable Object that holds ONE
on-demand AMQP 1.0 connection to the Danish NAP
(Dataudveksleren, Azure Service Bus) and turns SIRI-ET messages
into estimated times / cancellations for Danish departure boards.

- Design: `~/workspace/proactivity/dk-realtime-receiver-2026-12-19/RECEIVER-DESIGN.md`
- Connection facts: `~/workspace/dk-realtime/CONNECTION.md`
- Code: generated — `worker.js` is built from
  `~/workspace/resrobot-web/functions/adapters/dkrealtime.js` by
  `node generate.mjs` (same pattern as the Waltti DO worker).
  Never edit `worker.js` by hand.
- Tests: `node tests/test-dk-realtime.mjs` in
  `~/workspace/resrobot-web/` (71 checks: codec golden bytes,
  SIRI fixtures, board join, full session against a fake broker,
  DO incl. eviction restore). Everything is verified up to the
  credential boundary; no live login has been attempted.

## Behaviour (honesty rules)

- On-demand: the DO connects only while someone has viewed a
  Danish board in the last ~3 minutes; it disconnects when
  interest lapses. Day budget: 10 h connected per UTC day.
- Stale backlog (ResponseTimestamp older than 10 min) is settled
  and dropped unparsed — old predictions never resurface.
- SIRI-ET carries times only. There are NO Danish vehicle
  positions in this feed and none are shown.
- Until this worker is deployed, bound and actually receiving,
  Danish boards stay timetable-labelled (`realtime:false`).
  Nothing is fabricated: the app side merges an update only on
  an exact stop + aimed-minute + line key match (with a guarded
  single-candidate fallback), and ambiguous matches are dropped.

## Deploy (Git / Workers Builds — NOT the dashboard editor)

The dashboard "Edit code" deploy does not run Durable Object
migrations, so deploy the Waltti way:

1. Push this folder's contents (`worker.js`, `wrangler.toml`,
   `package.json`, `generate.mjs`) to a GitHub repo/folder the
   Cloudflare account can see, or connect this folder via
   Workers Builds (Workers & Pages → Create → Workers →
   Connect to Git), root directory = this folder.
2. First deploy creates the `DkRealtimeDO` class via the `v1`
   migration in `wrangler.toml`.
3. **Petri's step (only he can):** Workers & Pages →
   `dk-realtime-do` → Settings → Variables and Secrets → add
   secret **`DK_SIRI_CLIENT_SECRET`** = the Dataudveksleren
   service account's adgangskode (from his Secure Vault entry).
   Never paste it anywhere else; it is not in this repo.
4. In the **migramus** Pages project → Settings → Functions →
   Durable Object bindings, add a cross-script binding:
   name `DK_REALTIME`, class `DkRealtimeDO`, script
   `dk-realtime-do`. (The Pages code already calls
   `fetchDkRealtimeUpdates(env, …)` and degrades to
   timetable-only when the binding is absent.)
5. App side ships as a normal Reskoll version afterwards
   (source is already wired; packaging was deliberately left
   undone while the v148 deploy was in flight).

## Adding datasets (subscription GUIDs)

`DK_SIRI_SUBSCRIPTIONS` (a var, editable in the dashboard) maps
dataset id → subscription GUID. All 11 datasets' GUIDs were
captured from the portal's subscribe popups on 2026-12-19
(788, 785, 789, 801, 783, 786, 787, 790, 808, plus bonus
799 Lokaltog and 800 Öresundståg — both confirmed attached)
and are set in wrangler.toml; the full register is in
~/workspace/dk-realtime/CONNECTION.md. Extending the JSON
needs no code change.

## Live spike checklist (first real connection)

The first spike (2026-12-19) stalled in `connect_timeout`
before authentication, invisibly. The session now reports
exactly where the chain stands on `/status`: `session.phase`,
`session.lastStep` (+ age), `session.trace` (the completed
steps: socket-open → sasl-header-sent/received →
sasl-mechanisms → sasl-init-sent → sasl-outcome-ok →
amqp-header-sent/received → open-sent/received →
cbs-begin-sent/received → cbs-attach-sent →
cbs-sender/receiver-attached → cbs-credit → put-token-sent/ok
per topic → data-begin-sent/received → data-attached per
dataset → ready), `session.bytesReceived`/`bytesSent` and
`session.lastSocketError` (raw socket/TLS error, if any). Read
those first — they name the stalling step directly.

Verify against the real broker, in this order, before calling
Danish boards "realtime" in any user-facing text:

1. SASL ANONYMOUS with the initial-response omitted is accepted
   (the sample tool omits it too).
2. Data-receiver attach without a `target` is accepted (sample
   omits it; a dynamic-node address is NOT requested).
3. Message volume per dataset and backlog size on first attach
   (the stale-drop protects the boards either way).
4. Raw SIRI samples vs the parser fixtures: real LineRef /
   StopPointRef spellings, and the SIRI↔GTFS match rate on
   København H + a Movia bus stop (target: the join lights up
   without loose-fallback ambiguity drops dominating).
5. TCP socket duration billing on the DO while connected
   (budget assumes short on-demand windows; if a single board
   view holds the socket much longer than the ~3 min interest
   window, revisit the idle timeout).
6. Multi-frame transfers: whether the broker repeats the
   transfer performative on continuation frames or sends bare
   continuations (both are handled; confirm which one occurs).
