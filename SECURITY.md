# Security policy

## Supported versions

Only the latest release receives fixes.

## Reporting a vulnerability

Please open a private security advisory on GitHub
(Security tab, "Report a vulnerability") instead of a public issue. Include
the version, the steps to reproduce and the impact you observed. You will get
a reply within a week.

## Design notes

- raftlab simulates its servers in one process. It opens no connections
  besides the dashboard listener and never touches a real network peer.
- `raftlab serve` listens on 127.0.0.1 by default and refuses any other
  address unless `-allow-remote` is given.
- Every API request needs the access token (header `X-Raftlab-Token`,
  `Authorization: Bearer`, or the `token` query parameter for the event
  stream and the export download). Tokens are compared in constant time. A
  random 128-bit token is created when none is given.
- Requests that change the simulation (`POST /api/control`: crash, restart,
  partition, propose) accept the token only from a header and only with a
  JSON body, so a cross-site form or link cannot trigger them. Bodies are
  capped at 4 KiB and unknown fields are rejected.
- Responses carry `Cache-Control: no-cache`, a restrictive
  Content-Security-Policy and `X-Frame-Options: DENY`.
- A live session pauses itself after 150,000 events to bound memory.
