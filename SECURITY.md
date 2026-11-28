# Security Policy

MegaChat handles authentication, session tokens, and private messages, so we
take security reports seriously.

## Reporting a vulnerability

**Please do not open a public issue for security vulnerabilities.**

Report privately through GitHub's
[private vulnerability reporting](https://github.com/thanhtranna/megachat/security/advisories/new)
(the **Security** tab → **Report a vulnerability**). If that is unavailable,
open a minimal issue asking for a private contact channel — without technical
details — and we will follow up.

Please include:

- A description of the issue and its impact.
- Steps to reproduce (a proof of concept if possible).
- Affected component(s): `gateway`, `chat-service`, `presence`, `push`, or infra.
- Any suggested remediation.

## What to expect

- **Acknowledgement:** within 3 business days.
- **Assessment & triage:** within 10 business days.
- **Fix & disclosure:** coordinated with you; we aim to patch high-severity
  issues before public disclosure and will credit you unless you prefer to
  remain anonymous.

## Scope

In scope: authentication/session handling, token issuance and revocation,
message authorization, rate limiting, and the service-to-service internal auth.

Out of scope: findings that require a compromised host or cluster, denial of
service from unrealistic load, and issues in third-party dependencies that
already have an upstream advisory (report those upstream, then let us know so we
can bump the dependency).

## Supported versions

This is a prototype; security fixes are applied to the `main` branch only.
