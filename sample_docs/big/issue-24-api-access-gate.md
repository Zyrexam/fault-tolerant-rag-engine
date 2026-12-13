# 24: API access gate and body cap

**What to build:** Port the upstream's API access policy: a Bearer token mode or an explicit loopback-only mode enforced on every route before the body is read, plus a 10 MiB total request-body limit. Optional hardening; the spec does not require it.

**Blocked by:** None (03 is done)

**Status:** ready-for-agent

- [ ] The app refuses to start when neither a token nor the explicit local-only flag is set.
- [ ] Bearer mode rejects missing, wrong, malformed and duplicate tokens with fixed errors that never echo the secret.
- [ ] Local-only mode rejects non-loopback peers, cross-origin requests and forwarding headers.
- [ ] An upload over 10 MiB is rejected with 413 before multipart parsing.
- [ ] Tests cover allow and deny for both modes.
