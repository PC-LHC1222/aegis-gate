# Security Policy

## Supported Versions

| Version | Supported |
| ------- | --------- |
| 1.0.x   | Yes       |
| 0.5.x   | Security fixes only |
| 0.1.x   | End of life |

## Security Architecture Notes

- Virtual API keys (`ag_...`) are never stored in plaintext; only per-key salted SHA-256 digests are persisted and verified in constant time (`hmac.compare_digest`).
- PII guardrail policies execute prior to upstream dispatch and cache lookup so sensitive values are never leaked to providers or cached unredacted.
- Admin Control Plane write endpoints require an explicit `admin_token` or an `admin`-scoped virtual key.

## Reporting a Vulnerability

Please report security issues privately through GitHub Security Advisories (**Security → Advisories → Report a vulnerability**) rather than opening a public issue.
