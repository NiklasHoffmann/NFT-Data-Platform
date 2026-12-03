# Security Policy

## Supported versions

Only the current `main` branch, which is what runs in production, receives security fixes.

## Reporting a vulnerability

Please do **not** open a public issue for security problems.

Report vulnerabilities privately through GitHub:
[Report a vulnerability](https://github.com/NiklasHoffmann/NFT-Data-Platform/security/advisories/new)
(Security tab → "Report a vulnerability").

Please include:

- what is affected (endpoint, worker job, package),
- steps to reproduce or a proof of concept,
- the impact you expect.

You can expect a first response within 7 days. Once a fix is released, the advisory is published and you are credited unless you prefer otherwise.

## Scope

In scope: the API (`apps/web`), the worker (`apps/worker`), and the shared packages in this repository.
Out of scope: third-party services the deployment uses (MongoDB, Redis, S3 storage, RPC providers) and denial of service through high request volume.
