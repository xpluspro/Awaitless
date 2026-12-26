# Security Policy

## Security Model & Trust Boundary

Awaitless (`awaitless-runner`) is a local CLI and **`stdio`-only** MCP server for durable command execution across local processes, SSH hosts, and Slurm clusters.

- **No network service:** Awaitless has no built-in HTTP server, network listener, or resident daemon. The MCP server only communicates over `stdio` with the local client that spawns it.
- **Privileged local execution by design:** Tools such as `run`, `submit_job`, and `run_job` intentionally execute caller-supplied commands with the permissions of the local OS user running Awaitless (and any configured SSH/Slurm credentials accessible to that user).
- **Caller trust assumption:** Any client able to invoke Awaitless MCP tools or the CLI is assumed to be trusted at the same privilege level as the invoking OS user.

## Deployment Guidance

- **Do not expose Awaitless to untrusted networks.** Never bridge the `stdio` MCP server through an unauthenticated HTTP / SSE / Streamable-HTTP gateway.
- If you run Awaitless behind a remote gateway or in a multi-tenant environment, the **gateway and host environment** are responsible for authentication, authorization, and OS-level isolation (for example, running inside a dedicated unprivileged user account, container, or VM).

## Out of Scope / Non-Vulnerabilities

The following behaviors are expected under the security model above and are not considered security vulnerabilities in Awaitless:

- Arbitrary command execution via `run`, `submit_job`, `run_job`, or CLI subcommands by a caller with access to the `stdio` process.
- Remote code execution resulting from wrapping the `stdio` MCP server in an unauthenticated network/HTTP proxy or gateway.
- Reading or writing arbitrary files accessible to the invoking OS user via `cwd`, `capture_logs`, or `artifacts`.

## In-Scope Security Issues

We welcome private reports for genuine security bugs within the intended trust boundary, including:

- Unintended secret or credential leakage into logs, SQLite metadata, or tool responses.
- Unsafe temporary file handling or local privilege escalation on shared multi-user hosts.
- Shell/argument injection bugs where properly quoted structured parameters break out of their intended remote SSH/Slurm command boundary unexpectedly.

## Reporting a Vulnerability

Please report suspected vulnerabilities privately via GitHub Security Advisories:

- https://github.com/xpluspro/Awaitless/security/advisories/new

Please include a clear description of the issue, affected version(s), and minimal reproduction steps. We will acknowledge receipt and follow up as soon as possible.
