# Security

`nmem-edge` proxies a personally owned knowledge base and holds credentials for
an upstream owner. Treat any report about authentication, session binding,
Space isolation, import/export paths, or credential handling as security
relevant.

## Reporting

Report privately through GitHub Security Advisories
("Security" -> "Report a vulnerability") on this repository. If advisories are
unavailable, email davidmusksun1993@gmail.com with `nmem-edge security` in the
subject.

Please do not open a public issue for a vulnerability.

## Scope

In scope: the crate in this repository, the shipped `nmem-edge.service` unit,
and the pinned owner-contract fixtures.

Out of scope: the upstream nmem server and its own MCP implementation, the
deployment host's systemd/credential configuration, and any third-party
transport (tailnet or tunnel) configuration.

## Supported versions

Only the latest commit on `main` is supported. There are no maintained release
branches.

## Deployment expectations

- Credentials are owner-only files referenced by environment variables; they
  are never committed and never accepted as direct environment values.
- Listeners bound to a wildcard address require authentication for MCP,
  `/healthz`, `/readyz`, `/metrics`, and `/debug/*`.
- The systemd unit runs as the unprivileged `nmem-edge` account with a strict
  sandbox; see `nmem-edge.service`.

## ostore delta lane credentials

`NMEM_EDGE_OSTORE_CREDENTIAL_FILE` must be mode 0600 and owned by the service user; the
lane refuses a looser file at startup. `NMEM_EDGE_OSTORE_NOTIFY_TOKEN_FILE` follows the
same rule, and the notification endpoint is disabled (`404`) when it is not configured,
so an unauthenticated caller can never trigger work. The object-store token should be a
read-only, prefix-scoped capability (`perm: ro`, `prefixes: ["nmem"]`), not the root
token. Plaintext object-store URLs are rejected unless they point at `127.0.0.1`.
