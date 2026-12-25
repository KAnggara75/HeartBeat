# Security Policy

## Supported Versions

Security updates are provided for the latest release on the `main` branch and the most recent container image published to `ghcr.io/kanggara75/heartbeat`.

| Version | Supported |
| ------- | --------- |
| `main` / `latest` | :white_check_mark: |
| Older `release-*` tags | :x: |

## Reporting a Vulnerability

If you discover a security vulnerability in **HeartBeat**, please **do not** open a public issue.

Instead, report it privately via **GitHub Private Vulnerability Reporting**:

1. Navigate to the **Security** tab of this repository.
2. Click **Report a vulnerability**.
3. Include a clear description, affected component/version, reproduction steps, and potential impact.

### Response Expectations

- **Acknowledgement**: Within 3 business days.
- **Triage & Assessment**: Within 7 business days, including severity evaluation and remediation plan.
- **Fix & Disclosure**: Coordinated release of a patched version and security advisory once resolved.

## Security Scope

Areas of particular sensitivity include:

- Credential, token, and secret handling (environment variables, `config.yaml`, and Spring Cloud Config via `scc2go`).
- TLS / mTLS certificate handling for Aiven Apache Kafka and HTTPS connections to Supabase.
- HTTP endpoints exposed by the daemon (`/healthz`, `/livez`, `/status`, `/trigger`, `/`).
- Multi-arch container image dependencies (`Dockerfile`).
