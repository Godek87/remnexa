# API keys, tenants and shared memory

## Identity model

The REST credential is an operator-generated 256-bit opaque Bearer key. The server
stores its SHA-256 digest through SecretStore, compares in constant time and checks
the secret on every new request. Do not edit a token to change its privileges.
The server creates actor/context from trusted configuration, not from document
text, request-supplied `tenant_id` or a model instruction.

```text
key ID → server grants → namespace alias → full MemoryNamespace
                                        tenant / org / domain / environment
                                        owner / workspace
```

Use a distinct namespace for each intended privacy boundary. The same namespace
can be shared deliberately by several applications with different keys. An alias
is a routing name, not a security secret. Changing its underlying scope/owner/
workspace points to a different identity; it is not an automatic migration.

Database FORCE RLS provides the tenant boundary; namespace predicates and canonical
RBAC add the finer scope boundary. This is not a claim that holders of arbitrary
database credentials are isolated like ordinary API callers.

## Current rights

| Setting | What it permits |
|---|---|
| `read` | Sources, history, jobs, search, method selection, timeline, curated recall |
| `write` | Source writes and, together with `read`, journal/curated writes, processing, methods, outcomes, resolutions |
| `forget` | Curated forgetting and source erasure; grant it only to an authorized operator |
| `can_export: true` | Archive export in addition to namespace read; operator import additionally needs write |

The current `write` right is **coarse**. There is no separate `ingest-only`,
`attest-outcome`, key-admin, token expiry or per-model billing scope. A backend
with read/write can submit feedback; therefore do not hand that key to an
untrusted autonomous writer and assume outcome attestation is separately protected.
Granular capabilities are part of the [delivery plan](../../BRAIN_MEMORY_CLIENT_DELIVERY_PLAN_RU.md).
`can_export` applies to the key, across its granted namespaces; there is no
per-namespace export toggle. A read key can already read source text page by page.

## Example operator configuration

[examples/server-config.json](examples/server-config.json) is a complete,
schema-validated example with two different customer scopes and four key IDs:

- `owner`: read/write/forget and archive permission for the first customer;
- `assistant`: read-only access to that customer's project;
- `backend`: read/write for its trusted application backend;
- `other`: read-only access to a second customer's separate namespace.

It contains references, no live tokens or DSN. It is a teaching configuration,
not a file to overwrite your current installation with. In particular, changing
an initialized namespace's owner/workspace would change its storage identity.

## Issue a new application key

1. Add a new `KeyGrant` to the existing private `config.json`, with a unique
   `credential_ref`, existing namespace aliases and explicit actions.
2. Generate the token using the operator CLI:

```sh
uv run --frozen remnexa issue-key \
  --directory /absolute/private/remnexa \
  --key-id assistant \
  --output /absolute/private/assistant.token
```

3. Restart the API and workers to load configuration/grant changes.
4. Transfer the output token privately to that application. Keep it out of the
   repository and browser. The server-side digest is not a client credential.
5. Verify an allowed read and a denied write using the actual application key.

`issue-key` does not add a key ID or namespace to configuration, and it refuses
to overwrite an existing credential. The current file-based control plane is an
operator workflow; there is no REST signup or public key-creation endpoint.

## Rotate and revoke

```sh
uv run --frozen remnexa rotate-key \
  --directory /absolute/private/remnexa \
  --key-id assistant \
  --output /absolute/private/assistant-new.token

uv run --frozen remnexa revoke-key \
  --directory /absolute/private/remnexa --key-id assistant
```

Rotation immediately replaces the digest for the same key ID. New requests with
the old token fail; there is no overlap period. For a planned no-downtime handover,
create a second key ID, restart to load it, deploy the new key to the client,
verify use, then revoke the old ID. Existing accepted/in-flight operations are not
retroactively cancelled. Worker credentials are checked between iterations.

Revocation removes the stored digest. Restore access by explicitly issuing a new
key for the configured ID. API key revocation does not delete stored memories.

## Browser, tenant and environment boundaries

Authenticate your end users in your application. Your backend chooses the correct
preconfigured namespace from trusted user membership; never trust a client-sent
alias alone. Avoid a single all-customer key in a browser. Keep staging and
production namespaces/credentials separate. Use HTTPS for remote connections;
the supplied server listens only on loopback.

Permission changes require process restart. There is no distributed quota service,
OIDC/SSO, OAuth token exchange, customer credential dashboard or billing integration
in this alpha. Those are explicit follow-up work, not hidden configuration options.
