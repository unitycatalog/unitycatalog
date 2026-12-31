# Unity Catalog Authentication and Authorization

You can start working with Unity Catalog Access Control integration with an external authentication provider
(e.g., Google Auth, Okta, etc.) via the following instructions.

It is important to note that Unity Catalog already has its own local user database to restrict user access. When you
work with an external authentication provider, we are now relying on that external provider (e.g., Google Identity)
to authenticate. For example, for access to Unity Catalog authenticated by Google Identity, a user must have a
Google Identity (e.g. gmail address) that is added to the local UC database.

![Unity Catalog Authentication and Authorization Simplified](../assets/images/uc-auth-diagram-simplified.png)

Throughout the next set of examples, we are using an external identity provider for authentication while the local
Unity Catalog database for authorization. The flow is as follows:

1. The user account used will **authenticate** against an external authentication provider to confirm the user is who
    they say they are (e.g., `bobbie@rocinante` is in fact Bobbie Draper on the Rocinante)
2. The user account is either **authenticated** and a *user token is provided* or **not authenticated**.
3. With the token at hand, the user account also needs to request if they are **authorized** to perform the task
    (e.g., the user can only read tables but not write any tables).  This authorization step is performed with the
    Unity Catalog database.
4. The user account is either **authorized** and they can perform the task or **not authorized**.

## Configure your External Identity Provider

To try out authentication and authorization, first configure your preferred external identity provider following their
instructions. Ultimately you will have configuration properties to configure:

* `etc/conf/server.properties` to fill in the Identity Provider authorization parameters
* [Optional] `ui/.env` so the [Unity Catalog UI](../usage/ui.md) can also use the same `client_id`.  

!!! note "Unity Catalog UI supported Identity Authentication Providers"
    Currently, the Unity Catalog User Interface supports Google Identity Provider.

You can follow [these instructions](./google-auth.md) if would like to use Google as your external identity provider.

Once you have configured your identity provider, the next step is to configure your Unity Catalog server settings.

## Configure UC Server Settings

Start by editing `etc/conf/server.properties` with the **Client ID** provided to you by the Identity Provider.
`bin/uc auth login` reads the **Client secret** from the `UC_SERVER_CLIENT_SECRET` environment variable, so set it in
the shell where you run that command; the server does not need it. Setting `server.client-secret` in
`server.properties` still works but is deprecated (see [Secrets](configuration.md#secrets)).

```sh
server.authorization=enable
server.authorization-url=https://accounts.google.com/o/oauth2/auth
server.token-url=https://oauth2.googleapis.com/token
server.client-id=<Client ID provided earlier>
server.allowed-issuers=https://accounts.google.com
server.allowed-jwks-uris=https://www.googleapis.com/oauth2/v3/certs
server.audiences=<Client ID provided earlier>
```

```sh
export UC_SERVER_CLIENT_SECRET='<Client secret provided earlier>'
```

### List authorization

For both Casbin and OPA, permission denials and client errors (HTTP 4xx) filter out
individual items. Unexpected errors during authorization or resource resolution fail
the whole request.

### OPA authorization

Casbin is the default authorization backend. To use Open Policy Agent (OPA) for privilege
decisions, add these settings to `etc/conf/server.properties` and restart UC:

```properties
server.authorization=enable
server.authorization.provider=opa
server.authorization.opa.decision-url=http://localhost:8181/v1/data/uc/authz
server.authorization.opa.response-timeout=PT5S
```

The decision URL is the full OPA data API URL for your policy package. It must use HTTP or
HTTPS, without credentials in the URL or a fragment. Use HTTPS or a trusted local connection.
Selecting OPA requires authorization to be enabled and a decision URL; otherwise startup fails.
Authentication and UC user provisioning work as before. UC does not forward the user's token
to OPA.

UC keeps its existing authorization expressions and asks OPA about each evaluated privilege,
including `OWNER`. For example, creating a table in `analytics.reports` can require:

| Privilege | Resource |
| --- | --- |
| `USE_CATALOG` | Catalog `analytics` |
| `USE_SCHEMA` | Schema `analytics.reports` |
| `CREATE_TABLE` | Schema `analytics.reports` |
| `CREATE_EXTERNAL_TABLE` | The external location, when an external table resolves to one |

Each privilege is a separate request. UC checks the existing `OWNER` alternatives too and
short-circuits when an expression allows or denies the operation. Path resolution, overlap
validation, and staging-table creator checks remain in UC.

For the `CREATE_TABLE` check, UC sends:

```json
{
  "input": {
    "principal": { "id": "<UC user UUID>", "email": "alice@example.com" },
    "privilege": "CREATE_TABLE",
    "resource": {
      "id": "<schema UUID>", "type": "SCHEMA", "name": "reports",
      "parents": [
        { "id": "<catalog UUID>", "type": "CATALOG", "name": "analytics" }
      ]
    }
  }
}
```

`principal.external_id` is included when provisioned on the UC user. UC has no group or role
membership to include; your policy can resolve it using your own data sources. Privileges and
resource types use uppercase enum names, such as `CREATE_TABLE` and `REGISTERED_MODEL`.
Names are local names. Parents are ordered from schema to catalog for data objects; schemas
have a catalog parent. Catalogs, external locations, credentials, shares, recipients, and the
metastore have empty parent arrays. The metastore has no name. Staging table IDs use resource type `TABLE`.
UC sends no native grants, owner fields, or cloud credentials.

For the table existence check, UC uses the stored table, schema, and catalog names and IDs
from the same lookup when building OPA input for those resources. If the lookup finds no
matching table, UC skips the OPA privilege checks for the request.

Authorizer wrappers that delegate to an implementation that uses captured names, such as
`OpaAuthorizer`, must forward `UnityCatalogAuthorizer.authorizeResolvedTable` to preserve
those names in policy input.

OPA must return a boolean `result.allow`:

```json
{ "result": { "allow": true } }
```

An explicit `false` follows UC's normal deny or list-filter behavior. Transport errors, timeouts,
HTTP errors, and missing or invalid decisions fail the UC request with HTTP 503. UC never falls
back to native grants. UC reuses identical checks within one expression evaluation or across list
items evaluated with the same expression. Full-access and BROWSE expressions have separate caches.
Other checks in the same request can repeat OPA calls. Decisions are not reused across requests.
The response timeout applies to each OPA call and is an ISO-8601 duration of at least 1 ms
(`PT0.001S`). UC also cancels pending OPA HTTP calls when the UC request times out or is cancelled.
A large list can still require calls for every item.

If the user, resource, or a parent is missing while building OPA input, the privilege check is
denied. Other UC metadata failures keep their UC error code, usually HTTP 500.

**Native permission APIs remain available.** Grant/revoke/list APIs still manage UC's native
records, but those grants do not affect OPA decisions. Resource creation and deletion also
maintain native owner and hierarchy records. Switching back to Casbin uses those records,
including changes made while OPA was selected. OPA's `OWNER`, `MANAGE`, and `READ_METADATA` decisions,
combined with UC's usage checks, control access to other users' native grants.

SCIM also asks OPA whether the target user has `OWNER` on the metastore before deleting or
deactivating that user. An allow decision prevents the change. Native ownership alone does not
provide this protection in OPA mode; the policy must grant metastore `OWNER` to protected users.

#### Try a policy

The example in [`etc/conf/opa-example.rego`](https://github.com/unitycatalog/unitycatalog/blob/main/etc/conf/opa-example.rego)
allows the local bootstrap account (`admin`) and looks up other privileges in OPA's own
`data.grants`. Replace this example with your policy for deployment.

From the repository root, start OPA 1.x:

```sh
opa run --server --addr=127.0.0.1:8181 etc/conf/opa-example.rego
```

In another terminal, add grants directly to OPA. Replace the UUID placeholders with the UC
catalog and schema IDs:

```sh
curl -X PUT http://localhost:8181/v1/data/grants \
  -H 'Content-Type: application/json' \
  -d '[
    {"principal":"alice@example.com","privilege":"USE_CATALOG","type":"CATALOG","id":"<catalog UUID>"},
    {"principal":"alice@example.com","privilege":"USE_SCHEMA","type":"SCHEMA","id":"<schema UUID>"},
    {"principal":"alice@example.com","privilege":"CREATE_TABLE","type":"SCHEMA","id":"<schema UUID>"}
  ]'
```

With Alice provisioned in UC, these grants let her create tables in that schema. An external
table under a registered external location also needs `CREATE_EXTERNAL_TABLE` on that location.
The example grants no table read or ownership privileges to Alice; add those to your OPA policy
as needed. OPA policy and data administration is separate from UC's grant APIs.

### Issuer and Audience Validation

When authorization is enabled, the server validates incoming identity tokens against configured issuers and audiences:

- **server.allowed-issuers**: Comma-separated list of allowed token issuers (exact match or wildcard with `*`). Tokens from issuers not in this list will be rejected. This prevents attackers from using their own identity provider to forge tokens.
- **server.allowed-jwks-uris**: Comma-separated list of exact JWKS URLs on other origins. By default, the discovery document's `jwks_uri` must use the issuer's scheme, host, and port. Set this property when the provider publishes keys on another origin. For example, Google requires `https://www.googleapis.com/oauth2/v3/certs`. Match the URL from discovery, including any explicit port; `https://host:443/certs` differs from `https://host/certs`. Wildcards are not supported. HTTPS issuers require HTTPS key URLs, even for configured URLs. HTTP issuers can use HTTP key URLs for local or private providers. Restart the server after changing this property.
  Each entry must be an absolute HTTP or HTTPS URL without credentials or a fragment.
  An invalid entry prevents server startup, even when authorization is disabled.
- **server.audiences**: Comma-separated list of expected JWT audience values. Tokens must contain an `aud` value matching one of these entries (exact match or wildcard with `*`). A single value of `*` disables audience validation (issuer and user checks still apply); that sentinel cannot be combined with other values.

#### Programmatic exchange (service principals)

Service integrations exchange an upstream OAuth access token on `POST /auth/tokens` without client credentials on the UC request. UC resolves the principal as follows:

1. **Email mode** — look up the user by the token `email` claim (or `sub` fallback). CLI and browser `id_token` exchange uses this path only; `azp` / `client_id` is not used, because that claim identifies the OAuth application, not the human.
2. **External id mode** — for `access_token` subjects, look up the user by OAuth client id (`azp`, or `client_id`) mapped to `externalId`. When the access token has no `email` claim, this is tried before `sub`.

Create UC users with a human-readable `email` for grants and set `externalId` to the OAuth client id for programmatic exchange. The issued UC access token always uses the resolved user's `email`.

User emails are stored in lower case and are unique, so `Alice@Example.com` and `alice@example.com` are one
user. Wherever an email is an input (SCIM create and `filter`, the token's `email` or `sub`, a grant's principal, a
new owner), it is compared in lower case, and the user's email is shown in lower case. Creating a user whose email
differs from an existing one only in case is a 409. Existing databases get this in schema step V33; see
[Steps that add a unique key](upgrades.md#steps-that-add-a-unique-key).

#### Browser cookie authentication

The authentication cookie uses `Secure`, `HttpOnly`, and `SameSite=Strict`.
Send `X-Requested-With: XMLHttpRequest` when requesting a cookie with
`POST /auth/tokens?ext=cookie`.
With authorization enabled, cookie-authenticated requests also need it,
except GET, HEAD, and OPTIONS. A missing or incorrect header returns HTTP 403 `PERMISSION_DENIED`.
The UI sends the header automatically. Cookie-based scripts must add it to writes.
Clients that use `Authorization: Bearer <token>` do not need this header.
Cross-origin browser requests with this header need CORS preflight approval.
The server does not enable cross-origin access.

#### Logout

`POST /auth/logout` revokes the server's own access token it is called with, sent as a Bearer token or the `UC_TOKEN` cookie, and clears the cookie if present.
A revoked token is rejected with HTTP 401 `UNAUTHENTICATED`, both on API requests and when exchanged on `POST /auth/tokens`.
A server-signed token without a known `type`, or a token other than `SERVICE` without an expiry, is rejected the same way (see [Upgrading](#upgrading)).
The revocation is stored in the database, so it holds across server restarts and all servers that share the database.
Logout does not revoke the server's admin token in `etc/conf/token.txt`, which is a service token rather than a login session.
In [external mode](#external-authentication-mode) logout does not revoke an identity provider's access token: it only clears the cookie, and the token keeps working until it expires or SCIM disables its user.

#### Multiple Identity Providers

You can configure multiple issuers and audiences by separating them with commas:

```properties
server.allowed-issuers=https://accounts.google.com,https://login.microsoftonline.com/{tenant-id}/v2.0
server.allowed-jwks-uris=https://www.googleapis.com/oauth2/v3/certs
server.audiences=your-google-client-id,your-azure-client-id
```

Wildcard issuers match a single DNS label per `*`:

```properties
server.allowed-issuers=https://*.dev.example.com
```

Wildcard audience patterns use the same `*` rules. For example, `https://*.dev.example.com`
accepts tokens whose `aud` includes `https://dev.dev.example.com` or
`https://backend.dev.example.com`:

```properties
server.audiences=unity-catalog-local,https://*.dev.example.com
```

When the identity provider issues per-client UUID audiences that cannot be pre-listed (for example
dynamic OAuth client IDs in `id_token.aud`), use `*` alone to skip audience validation while still
enforcing issuer and user checks:

```properties
server.audiences=*
server.allowed-issuers=https://*.dev.example.com
```

#### Wildcard issuer security

With exact-match issuers, the server only fetches JWKS from a fixed set of identity providers.
Wildcard issuer patterns such as `https://*.dev.example.com` are evaluated **before** signature
verification: a token whose `iss` matches the pattern determines which host the server contacts
for OIDC discovery and JWKS. An unauthenticated caller who can mint tokens with arbitrary `iss`
values under that pattern can steer JWKS fetches (an SSRF-style surface).

Use wildcard issuers only where necessary, only for domains you control, and avoid patterns that
cover internal or sensitive hosts. Prefer exact issuer URLs and `https://` issuers when possible.

#### Signing-key requests

The server rejects discovery and JWKS redirects and limits response size and wait time. Issuer URLs
cannot contain credentials, a query, or a fragment. JWKS URLs cannot contain credentials or a fragment.

The server caches external providers and signing keys with size and lifetime limits. Concurrent
requests for one issuer share discovery. Failed discovery requests have a retry delay. Each provider
caches the full signing-key set and limits HTTP refreshes, including failed requests. Unknown key IDs
do not block keys already in that set. A newly published key can require a wait until the next allowed
refresh. Provider expiry removes the cached keys.

Each distinct wildcard issuer can trigger discovery. The provider cache does not limit discovery
requests across different issuers, and cache eviction can cause an earlier reload.

The issuer allowlist and extra JWKS URLs define trusted destinations, including their DNS records.
These settings do not replace network egress rules.

#### Upgrading

When upgrading, set `server.allowed-jwks-uris` for each provider whose keys use another origin.
For Google deployments that do not use Helm, set
`server.allowed-jwks-uris=https://www.googleapis.com/oauth2/v3/certs` in `server.properties`
before starting the new server. Helm includes this URL by default.

Move `server.client-secret` from `server.properties` to the `UC_SERVER_CLIENT_SECRET` environment variable of the shell
where you run `bin/uc auth login`; the server does not read it. The file still works, but is deprecated (see
[Secrets](configuration.md#secrets)).

Set `server.token-signing-private-key-file` to your own private key. To keep the tokens issued before the upgrade
working, point it at the key the server already has, `etc/conf/private_key.der`, or a copy of it; a new key makes
those tokens fail with 401. Some older tokens fail even with the same key (see the token changes below). This setting requires a private key with CRT fields. If the existing key lacks CRT
fields, leave the setting unset and keep its matching `public_key.der` in the configuration folder. A server without
the setting keeps signing with the key it generated in `etc/conf`, which is deprecated (see
[Configuration](configuration.md#configuration)).

The server no longer writes the admin token to `etc/conf/token.txt`, and deletes that file at startup; if it cannot, it
logs a warning, so delete the file yourself. Use `bin/uc-admin-token` instead (see [Testing User and Admin
Authentication](#testing-user-and-admin-authentication)). Copies of the old token stay valid until the signing key
changes, so change the key to revoke them: point the token signing key file setting at a new key, or, with the generated
key, delete `etc/conf/private_key.der` and `etc/conf/public_key.der`. A server reads its key only at startup, so restart
every server instance that uses the old key. Every token signed with the old key stops working once it is restarted.

When the server uses the deprecated `etc/conf` key folder, it derives the public key from
`private_key.der` when that key contains the required RSA CRT fields. It creates a matching
`public_key.der` on a best-effort basis for compatibility with earlier versions; if it generates a
new private key, it replaces any existing public key file with the matching one. On later starts, an
existing public key file is left untouched. Older RSA private keys without CRT fields still require a
matching `public_key.der`; the server verifies the pair when it starts.
Generating the folder key uses a hard link. A failed hard link fails startup with the underlying
error; set `server.token-signing-private-key-file` to an operator-provided key instead.

Other changes to the server's own tokens:

- A token the server signed must have a known `type` claim (`SERVICE`, `ACCESS` or `SCIM`), and a token other than `SERVICE` must have an
  expiry (`exp`). Otherwise the request gets 401 `Access token has a missing or unknown type` or an expiry error.
  The same check applies on `POST /auth/tokens` when `internal` is one of the allowed issuers. Keeping the signing
  key does not make such a token work again: `ACCESS` tokens without an expiry from UC v0.5.1 and earlier, and the
  tokens the Helm `create-users` job minted without a type in chart versions through v0.8.0, are rejected. Mint
  them again: sign in or exchange the identity provider token again, run `bin/uc-admin-token` for an admin token,
  or run the `create-users` job of this chart version again. `SERVICE` tokens do not need an expiry.
- An identity provider token whose signing key id is not in the issuer's key set, on token exchange, gets 401
  `Unknown signing key`. An issuer whose key set cannot be fetched, is not JSON, is empty, or has no `keys` array
  still gets 500, including for the next 6 seconds, when key fetches are rate limited. The server's own tokens are
  checked with the server's key and ignore the key id.
- A token signed with a different key always gets 401. Before, one with a key ID the server did not know got 500,
  which clients such as the Spark connector retried.
- The server's own tokens must be signed with RS512. Before, RS256 and RS384 tokens signed with the server's key were
  also accepted; the server and the Helm chart have always signed with RS512.
- The server no longer writes `etc/conf/key_id.txt` or `etc/conf/certs.json`, and leaves existing ones in place. An
  earlier version generates a new key when `key_id.txt` is missing, so before rolling back a server that was first
  started on this version, create `etc/conf/key_id.txt` with any value, for example `uc`. Before rolling back, check
  that `etc/conf/public_key.der` exists and contains the public key for `etc/conf/private_key.der`; this release
  repairs a stale public file when it generates a new private key but leaves existing files untouched on later
  starts. Restore the matching public key before starting the earlier version if the file is absent or does not
  match. An earlier version reads `private_key.der` as PKCS #8 DER and `public_key.der` as X.509
  SubjectPublicKeyInfo DER, and it does not read PEM. If `public_key.der` is PEM text, convert it in
  place with `openssl pkey -pubin -in etc/conf/public_key.der -outform DER -out etc/conf/public_key.der.tmp`
  and rename `public_key.der.tmp` over `public_key.der`. If `private_key.der` is already in the DER
  format, recreate its matching public key before rollback with:

  ```sh
  openssl rsa -in etc/conf/private_key.der -inform DER -pubout -outform DER -out etc/conf/public_key.der
  ```

  An earlier version also ignores the key file setting, so before rolling back a server that uses it, write its
  key to `etc/conf` in the formats an earlier version reads:
  `openssl pkcs8 -topk8 -nocrypt -in private_key.pem -outform DER -out etc/conf/private_key.der` and
  `openssl rsa -in private_key.pem -pubout -outform DER -out etc/conf/public_key.der`.
- A newly generated `etc/conf/private_key.der` is readable by its owner only, on file systems with POSIX permissions.
  Run `bin/uc-admin-token` as the user that runs the server, from the directory the server starts in, with the same
  environment.
- With authorization enabled and no key file setting, the server logs a warning at each start.
- Helm: use the server image from the chart's release, which is the default. An older server image ignores the key
  file setting and generates its own key in each pod, so tokens from other pods and from the create-users job are
  rejected.
- Helm: an earlier chart requires `key_id.txt` in the key Secret: with `jwtKeypairSecret.create: true` its render fails,
  and with `create: false` its init container exits. A Secret this chart creates has none, and neither does one made
  with the [Helm guide](helm.md#token-signing-key). Before rolling back to an earlier chart, add a `key_id.txt` key with
  any value to the Secret.
- Helm: if the key Secret holds both `private_key.pem` and `private_key.der`, the chart uses `private_key.pem`.
- Helm: a key file setting set through `server.config.override` or `extraProperties` must point at the key in the key
  Secret. The create-users job signs with that key and retries without a limit, so with another key the install or
  upgrade waits until Helm's timeout.

### External authentication mode

By default (`server.authentication.type=internal`), people and machines call the server with its own token, which
`POST /auth/tokens` issues in exchange for an identity provider's token. In `external` mode they send the identity
provider's access token directly:

```properties
server.authorization=enable
server.authentication.type=external
server.authentication.idp.okta.issuer=https://example.okta.com/oauth2/<authorization server id>
server.authentication.idp.okta.audience=unitycatalog
server.authentication.idp.okta.subject-claim=OKTA
```

- Add one `server.authentication.idp.<name>.*` block per identity provider. `<name>` is the name you give its SCIM
  token with `bin/uc-admin-token --idp <name>`. Set these keys in `server.properties`, or only in environment
  variables, such as in a Helm chart: `UC_SERVER_AUTHENTICATION_IDP_<NAME>_<ATTRIBUTE>`, where the attribute is
  `ISSUER`, `AUDIENCE`, `SUBJECT_CLAIM`, `TOKEN_TYPE` or `REQUIRED_SCOPE`. A block set only in the environment is
  named `<NAME>` in lower case, so `UC_SERVER_AUTHENTICATION_IDP_OKTA_PROD_ISSUER` sets the block `okta_prod`, the
  name for `--idp`. An environment variable also overrides the key of a block in `server.properties` whose name gives the same
  variable, so `UC_SERVER_AUTHENTICATION_IDP_OKTA_PROD_ISSUER` overrides the issuer of a block `okta-prod` in the file
  instead of adding a block `okta_prod`. The server refuses to start when two blocks in `server.properties` would share
  such variables (`okta-prod` and `okta_prod`), and logs a warning for a `UC_SERVER_AUTHENTICATION_IDP_*` variable it
  can't parse.
- `issuer` must equal the token's `iss`, or be a pattern with `*`, where each `*` matches one DNS label, as in
  `server.allowed-issuers` (for example `https://*.realm.example.com`, one realm for each tenant). A block with an exact
  issuer is matched first; a token whose issuer matches more than one pattern block gets 401. The server refuses to
  start with a bare `*`, a pattern that matches `internal`, or two blocks with the same issuer. A user is linked to the
  token's own `iss`, not to the pattern, and each tenant's keys are loaded and cached for its own issuer (see
  `server.authentication.jwks-cache-size`). Use patterns only for domains you control: whoever can create a tenant name
  under the pattern can run an identity provider that the server trusts. A block with a pattern links only users that
  are pinned to the token's `iss`: the first call of a user that is not pinned, or is pinned to another issuer, gets
  403 `User <email> isn't pinned to issuer <iss>`, so the same email in another tenant can't take the user. Pin a user
  before its first call, as the admin or as the identity provider's SCIM token, with the `issuer` attribute of the SCIM
  extension `urn:unitycatalog:scim:schemas:extension:2.0:User`: in the body of a `POST` to `/scim2/Users` or a `PUT`
  to `/scim2/Users/{id}` (the body's `id` must equal `{id}`), or with a `PATCH` operation on `/scim2/Users/{id}` with
  the path `urn:unitycatalog:scim:schemas:extension:2.0:User:issuer` (a `remove` clears it), or with `bin/uc user create --issuer <iss>` and `bin/uc user update --id <id> --issuer <iss>`.
  The admin may pin any issuer; a SCIM token may pin only its own users, and only to an issuer that its block matches
  (else 400). A pin can't be changed or cleared once the user is linked (else 400; sending the same issuer is accepted), and a `GET` returns it. A block with an exact
  issuer links a user that is not pinned, or is pinned to that issuer. `audience` must be one of the token's
  `aud` values. Signing keys are read from the issuer's discovery document, with the
  same rules and caching as the token exchange (see [Signing-key requests](#signing-key-requests)): when the keys
  can't be fetched, the identity provider's tokens are refused until they can.
- `subject-claim` names the claim that identifies the person or machine. `SUB` (the default) reads `sub`, the OIDC
  standard, for example with Keycloak. `OKTA` reads `uid` for a person and, in a token without `uid`, `cid` for a
  machine, only when the token's `sub` equals `cid` (as in Okta's default client-credentials tokens); it never uses
  Okta's `sub` as the identity, which an Okta admin can map to any value. `ENTRA` reads `oid`, the immutable object
  id of a user or service principal; Entra's `sub` is different for each application and is never read.
- `token-type` (optional) is the header `typ` that tokens must have, such as `at+jwt` (RFC 9068). When set, a token
  with another or no `typ` gets 401 `Access token type is <typ>, not <token-type>`. Not every identity provider
  sets it (Entra uses `JWT` for access and ID tokens alike), so it is off by default. Set the block's `audience` to
  the API, not to a client id, which is the audience of an ID token.
- `required-scope` (optional) is a scope that tokens must carry: as a value in `scp` (an array or a space-separated
  string), in `scope` (a space-separated string), or in `roles` (an array; Entra's app-only tokens carry application
  permissions there). A token without it gets 401 `Access token lacks scope <scope>`. ID tokens carry no scope, so
  this also refuses them.
- The token must be a JWT access token with an expiry. It is refused with 401 when its signature, expiry or audience
  is wrong, and with 403 when its issuer is not configured. Its `iat` and `nbf` may be up to 60 seconds ahead of
  the server's clock, for an identity provider whose clock runs ahead; the expiry has no such leeway.
- `server.allowed-issuers` and `server.audiences` are not used in this mode, and the server logs a warning at startup
  when either is set. They keep working as before in `internal` mode.
- With no block, the server starts and logs a warning: only its own tokens (see below) are accepted. A block can't
  use the issuer `internal`, which the server's own tokens carry.

The first call of a person or machine links their UC user, found by the token's `email` claim; after that, only the
claim from `subject-claim` counts, so a later email change in the identity provider does not matter:

- The token needs an `email` claim for the first call. Okta access tokens have none by default: add a claim `email`
  with the value `user.email` to the access tokens of your custom authorization server. For a machine, add one to its
  application's tokens. A token without one is refused with 401 `Access token has no email claim` unless the next rule
  links it.
- A token with no `email`, a person's or a machine's, links the enabled, unlinked user whose SCIM `externalId` equals
  the claim named by `subject-claim` (the token's id, not its `azp`). Machine tokens are the usual case, since they
  rarely carry an email; a person's token with no email links the same way when its id matches. Set the machine's
  `externalId` to `cid` with `OKTA` (the client id), to the service-account user's id with `SUB` on Keycloak (its
  token's `sub`), and to the service principal's object id with `ENTRA`. The same rules apply as for an email link:
  never `admin`, an IdP principal or a disabled user, and only once.
- Only an enabled user that is not yet linked is linked, never the `admin` user or a user marked as an identity
  provider's SCIM principal; a linked user's tokens get 403 once it is marked as one. A user linked to another
  identity gets 403 `User not allowed: <email>`, as does a token whose email has no user: create the user first (SCIM
  or `bin/uc user create`).
- The first link refuses a token whose `email_verified` claim is present and is neither `true` nor `"true"`, with 401
  `Access token's email is not verified`. A token without the claim still links, since Entra has no such claim and
  Okta omits it from access tokens by default. Once a user is linked, the email is not read again.
- When SCIM reactivates a user (`active` from false to true), the link is cleared (the pin stays) and the next call links again, so an
  Okta rehire (which reuses the deactivated user) does not inherit the old person's identity. From then on, only a token
  issued at or after the reactivation (its `iat`, compared in whole seconds) is accepted for the user, on the first call
  and on every later one, even when Okta keeps the same `uid`; the old person's unexpired token, or any token without
  `iat`, gets 401 `Access token was issued before this user was reactivated; get a new token.` while the user is
  unlinked, and 403 `User not allowed: <email>` once another identity is linked. If the identity provider's clock is
  behind the server's, a token issued just after the reactivation can carry an earlier `iat` and is refused; a token
  issued later links. `server.authentication.reactivation-skew-seconds` (0 to 60, default 0) accepts a token issued up
  to that many seconds before the reactivation. The trade-off: when the identity provider reuses an email for a new
  person, the previous holder's token issued within that window can link the row again.

In `external` mode the server's own tokens work only for the bootstrap admin (`bin/uc-admin-token`) and for identity
providers' SCIM tokens. Its access tokens get 401, and `POST /auth/tokens` returns 501 `Token exchange is disabled in
external mode`.

To move engines to the identity provider's token one at a time, set
`server.authentication.external.accept-internal-tokens=true` (default `false`). While it is on, `POST /auth/tokens`
works as in `internal` mode (with `server.allowed-issuers` and `server.audiences`) and this server's access tokens are
accepted, next to the identity providers' tokens. The server logs a warning at startup while it is on. Turn it off
when every client sends the identity provider's token.

The signing keys of up to 100 issuers are cached (each issuer when blocks use patterns). A deployment with more active
issuers, for example one realm for each of many tenants, sets `server.authentication.jwks-cache-size` to at least that
number; an evicted issuer loads its discovery document and keys again on its next token.

### Permission-check migration

`server.authorization.strict-privilege-checks` is a temporary migration setting. It defaults to
`true` and will be removed in a future release. Permission fixes that use this setting apply the
corrected rules by default. With OPA, this setting also changes which privileges UC asks OPA
to authorize.

The setting covers:

- [Grant validation](#valid-privilege-grants): Reject new grants on the wrong object type.
  `MANAGE` grants are always validated. Existing invalid grants can still be removed.
- [Iceberg credentials](#table-credential-permissions): returning credentials from `loadTable`
  or `loadCredentials` requires `USE CATALOG`, `USE SCHEMA`, and `SELECT`, or ownership at each level.
- Table metadata: `MODIFY` no longer substitutes for `SELECT` for table details, listings,
  and existence checks across the UC REST, Delta, and Iceberg REST APIs. Existing usage and
  ownership rules still apply.
- Volume rename by an owner: Also require permission to create volumes in the containing schema.
- Model rename by an owner: Also require permission to create models in the containing schema.

The access checks apply only when `server.authorization=enable`.
Grant validation also applies when authorization is disabled.

To keep the previous rules during a migration, set:

```properties
server.authorization.strict-privilege-checks=false
```

The setting does not disable authorization. It selects the previous rules for these checks,
including access that the corrected rules would deny. Use `false` only while updating applications
and grants. Set it back to `true` when the migration is complete.

Use the same value on every server instance. Restart each instance after changing it.

### Native policy storage

Casbin stores grants in `casbin_rule`. The server tries to add the index below at startup if it is
missing. The index limits the rows scanned by permission changes. Creating it requires the `INDEX`
privilege on MySQL and ownership of `casbin_rule` on PostgreSQL. If setup fails, the server logs a
warning and continues to start. On MySQL, ownership transfers can still block unrelated grants and
revokes until the index exists. Ask a database administrator to run:

```sql
CREATE INDEX idx_casbin_rule_resource ON casbin_rule (ptype, v1, v2);
```

Use this exact index name and column order. The server checks the name alone.

### Multiple server instances

This section applies to Casbin. With OPA, `server.authorization.policy-refresh` does not change
authorization decisions.

Authorization decisions use an in-memory Casbin policy loaded from the shared `casbin_rule` table.
A grant or revoke written on one server process is not visible to other processes until they reload
that table.

Refresh is **off by default**. For any multi-instance deployment that shares one database (HA,
rolling updates, horizontal scale), set:

```properties
server.authorization.policy-refresh=true
```

Optional tuning:

| Property | Default | Purpose |
|---|---|---|
| `server.authorization.policy-refresh-interval` | `PT1M` | How often each instance polls `casbin_rule` |
| `server.authorization.policy-refresh-min-probe-interval` | `PT1S` | Minimum gap between deny-path `max(id)` probes. Quiet traffic is unlikely to wait. Lower toward `PT0S` under heavy 403 load for faster grant visibility; that increases `casbin_rule` queries. |

Each poll compares the policy row count and maximum row ID. Concurrent commits can leave both
values unchanged, so a poll can miss an ownership transfer until another detectable policy change
or a restart. The poll interval is not a guaranteed revocation deadline. A stale deny can trigger
one `max(id)` probe before returning 403. Concurrent denials and list-filter items share a probe
that started after the request.

### Valid privilege grants

Each privilege can be granted only on the object types below. Catalog and schema grants still
apply to their matching child objects. For example, catalog `SELECT` applies to the tables in
that catalog.

Grant validation also runs when `server.authorization=disable`.

| Privilege | Object types |
| --- | --- |
| `CREATE CATALOG`, `CREATE STORAGE CREDENTIAL`, `CREATE SHARE`, `USE SHARE`, `CREATE RECIPIENT`, `USE RECIPIENT` | Metastore |
| `USE CATALOG`, `CREATE SCHEMA` | Catalog |
| `BROWSE` | Catalog, external location |
| `USE SCHEMA`, `CREATE TABLE`, `CREATE FUNCTION`, `CREATE VOLUME`, `CREATE MODEL` | Catalog, schema |
| `SELECT`, `MODIFY` | Catalog, schema, table |
| `EXECUTE` | Catalog, schema, function, registered model |
| `CREATE MODEL VERSION` | Catalog, schema, registered model |
| `READ VOLUME`, `WRITE VOLUME` | Catalog, schema, volume |
| `CREATE EXTERNAL LOCATION` | Metastore, storage credential |
| `READ FILES`, `WRITE FILES`, `CREATE EXTERNAL TABLE` | External location, storage credential |
| `CREATE EXTERNAL VOLUME`, `CREATE MANAGED STORAGE` | External location |
| `READ METADATA` | Metastore, catalog, schema, table, function, volume, registered model, external location, storage credential |
| `MANAGE` | Catalog, schema, table/view, volume, function, registered model, external location, storage credential |

Volume write credentials require `USE CATALOG` and `USE SCHEMA`, plus both `READ VOLUME`
and `WRITE VOLUME`. Volume ownership satisfies the volume check. Catalog or schema ownership
satisfies only that parent's usage check. This applies to both volume and path credentials.

For example, `USE CATALOG` on a schema is invalid. Grant it on the containing catalog instead.
If any addition is invalid, the server rejects the full request with `INVALID_ARGUMENT` before
saving its grants or revokes.

After an upgrade, existing grants stay in place. The server does not remove invalid grants
automatically. You can still remove them through the permissions API. Update grant scripts
to use the correct object types before adding or reapplying grants.

### MANAGE

`MANAGE` permits full metadata and grant inspection, grant changes, supported metadata updates,
deletion, and ownership transfer. Managers can grant themselves other privileges, including data
access.

Catalog and schema grants also cover their children. Usage grants are required only above the
scope where `MANAGE` is granted. A schema grant needs `USE CATALOG`. A grant on an object inside
a schema needs both `USE CATALOG` and `USE SCHEMA`. Catalogs, external locations, and storage
credentials need no usage grants.

The metastore does not support `MANAGE`.

Renaming a catalog, schema, table, volume, or registered model through `MANAGE` also requires
the matching creation permission. This applies even when strict privilege checks are disabled.

### Discover objects with BROWSE

Catalog `BROWSE` lets a user discover the catalog and its schemas, tables, views, functions,
registered models, and volumes without usage grants. External location `BROWSE` applies only to
that location. Native metadata get and list APIs require `include_browse=true` to use these
grants. The [table existence check](../usage/api/tables.md#how-to-check-whether-a-table-exists)
always honors catalog `BROWSE`.

Ordinary access returns full metadata. Otherwise, BROWSE returns `browse_only=true` and the
object's discovery fields. Catalogs and schemas keep their properties and storage paths.
Tables hide storage details, properties, and view definitions. Functions hide `routine_definition`.
Models and volumes keep their storage paths. External locations hide credential references.
BROWSE does not permit data access, credentials, changes, or engine table loads.

Lists can mix full and browse-only objects. A filtered page can be empty and still have a
`next_page_token`; continue until the token is absent.

### Ownership transfer

Set `owner` in an object's PATCH request to transfer ownership to an existing user. Function PATCH
requests support only ownership changes, and table PATCH requests support ownership changes and
`new_name`. Renaming a table or view needs permission to drop it and to create a table in its
schema, as with the Delta and Iceberg rename endpoints. Through PATCH, a metastore admin can
also rename any table. For views, functions, and models, a user
can transfer ownership to themselves; a metastore admin can transfer to another user.

Omit `owner` when updating other fields. In v0.3.0, credential and external location PATCH
requests accepted `owner` but ignored it. These requests now transfer ownership when `owner`
is set. Update clients that copy an object's old owner into PATCH requests. No database
migration is required.

Catalog, schema, volume, and registered model PATCH requests also accept `owner` for ownership
transfer.

The object owner and its `OWNER` grant are saved in one database transaction. After commit,
the server reloads its local permission cache. Enable [policy refresh](#multiple-server-instances)
on every instance to detect changes from other servers, subject to its concurrent-commit limitation.

If the local reload fails, the request returns `UNAVAILABLE` even though the transfer may have
committed. With native authorization, permission checks on this instance deny every user,
including metastore admins, until a reload succeeds. A denied request retries the reload even
when policy refresh is disabled. Native grant changes and permission listings also retry the
reload. Read the owner after recovery before retrying a transfer.

Creation also saves its `OWNER` grant and any parent permission link in the resource transaction.
A failed cache load returns `UNAVAILABLE` after creation commits. Later denied requests and native
grant operations retry the load, even when policy refresh is disabled. Read the object after
recovery before retrying creation.

### Restart the UC Server

Now that the Google Authentication is configured, restart the UC Server with the following command.

```sh
bin/start-uc-server
```

Behind the scenes, on startup, the UC server will configure itself with the following:

* Creation of an internal signing key in `etc/conf` on first start, unless the
  [token signing key file](configuration.md#configuration) is set; generating the key is deprecated
* Creation of an admin account in the user database
* Granting the admin account as the metastore admin for the server

## SCIM provisioning

Identity providers provision groups through `/api/1.0/unity-control/scim2/Groups`. The metastore
owner and an identity provider with a [SCIM token](#give-an-identity-provider-a-scim-token) can call
it. An identity provider sees and changes only its own groups; see
[Users and groups an identity provider owns](#users-and-groups-an-identity-provider-owns).

* `PATCH` removes members either with a filter (`members[value eq "<id>"]`) or with a `value` list
  of members (`{"op":"Remove","path":"members","value":[{"value":"<id>"}]}`), which is what
  Microsoft Entra ID sends.
* `excludedAttributes=members` on `GET /Groups` and `GET /Groups/{id}` leaves `members` out of the
  response. Other attribute names are ignored.
* `/scim2/ServiceProviderConfig`, `/scim2/ResourceTypes` and `/scim2/Schemas` describe the
  supported SCIM features, resource types and attributes.

## Testing User and Admin Authentication

The following steps allow you to test user and admin authentication to your local Unity Catalog.

### Use admin token to verify admin user is in local database

`bin/uc-admin-token` prints an admin token signed with the server's key. Like the server, it reads `etc/conf` in
the current directory and the `UC_` environment variables, so run it from the directory you start the server in, with
the same environment; the server does not write the token to a file. The token does not expire, so treat it like the
key itself. The following command uses it to view the user list.

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" user list
```

The output should look something like this

```console
┌────────────────────────────────────┬───────┬───────┬───────┬─────┐
│                 ID                 │  NAME │ EMAIL │ STATE │ ... │
├────────────────────────────────────┼───────┼───────┼───────┼─────┤
│c6e354c9-ec27-4815-9212-4bdb4fdbfea4│Admin  │admin  │ENABLED│ ... │
└────────────────────────────────────┴───────┴───────┴───────┴─────┘
```

### Give an identity provider a SCIM token

An identity provider such as Okta provisions users through the SCIM API (`/api/1.0/unity-control/scim2/`) with a token
of its own, not the admin token. Create a user for it, then mint its token; `--lifetime` is an ISO-8601 duration and
has no default:

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" user create --name "Okta SCIM" --email okta-scim
bin/uc-admin-token --scim-principal okta-scim --idp okta --lifetime P90D
```

- The token is accepted only under `/api/1.0/unity-control/scim2/`, and only for the users and groups that identity
  provider created (see "Users and groups an identity provider owns" below). Identity provider principals are users
  the admin created, so the token can't see or change them (404), its own included. Only the admin manages those.
  Elsewhere it gets 403.
- A PUT that changes `externalId` or email is accepted only on users it owns (a PUT stores the new `externalId`; the
  stored email stays); any other user is not found (404). Token exchange signs in a user by email, and an OAuth client
  as the user with that `externalId`, so the token can't take over a user the admin or another identity provider
  created.
- `--idp admin` is refused: `admin` is the owner name of the users and groups the admin creates.
- `bin/uc-admin-token` opens the server's database from `etc/conf/hibernate.properties`, as
  `bin/start-uc-server --upgrade-schema` does, and marks the user as the identity provider's principal. That user can no
  longer sign in, and can't be marked for another identity provider. It refuses the `admin` user, and a user an
  identity provider created: the principal must be a user the admin owns.
- With the default H2 file database, stop the server before you run it: H2 lets one process open the file.
- Mint after `bin/start-uc-server --upgrade-schema`: `bin/uc-admin-token` refuses the databases that server start
  refuses (schema steps not applied yet, one of a newer release, a failed or edited step, a schema that differs from the
  steps, or an H2 file that does not exist), and an in-memory one. It does not change the schema itself. The `--idp`
  name can have at most 255 characters.
- To rotate the token, mint a new one, give it to the identity provider, and let the old one expire.
- To pause the token, disable the user: the token is refused on its next request. Enabling the user again restores
  its tokens that have not expired.
- To revoke the token for good, delete the user, for example with
  `bin/uc --auth_token "$(bin/uc-admin-token)" user delete --id <id>`. This works once a delete removes the user: a
  user created again with the same email then gets a new id, so the old tokens never work again. Today a delete only
  disables the user, so creating it again gets 409.
  <!-- TODO(#2207): a user delete removes the row, so a user created again gets a new id. -->

### Users and groups an identity provider owns

Every user and group has an owner: `admin`, or the name of the identity provider whose SCIM token created it. SCIM
responses show it in the extension `urn:unitycatalog:scim:schemas:extension:2.0:Owner` as `owner`. Users and groups
that existed before the upgrade are owned by `admin`.

- An identity provider sees and changes only its own users and groups. Any other is not found (404) for it, so when it
  looks for a user or group the admin created it finds none, and its create gets 409: emails and group names are
  unique across the admin and every identity provider.
- The admin sees every user and group, but can't update, deactivate or delete one an identity provider owns, or
  replace (PUT), rename or delete its group (403). To move a user under an identity provider, delete it in Unity Catalog,
  let the identity provider create it again, and grant its privileges again. This works once a delete removes the user;
  today a delete only disables it, so the identity provider's create gets 409.
  <!-- TODO(#2207): a user delete removes the row, so the re-create works. -->
- A group has two member lists: the identity provider's and the admin's. A user is a member if it is in either. Each
  side adds, removes and replaces members only in its own list, so the identity provider's push never removes a
  member the admin added. The admin sees both lists in the owner extension (`idpMembers`, `adminMembers`); the
  identity provider's `members` shows only its own list. The admin's `members` joins both lists, so on an identity
  provider's group the admin can add and remove members but not replace them (400): writing back the members it read
  would keep them after the identity provider removes them. Removing a member only the identity provider added
  changes nothing, as for any user who is not in the admin's list.

### Try to log in with no user in the local database

As noted earlier, Unity Catalog has a local database that contains the users allowed to access it. While an
administrative account was created, no user account has been created yet. Thus, the following command **will fail**.

```sh
bin/uc auth login
```

Your browser will open and you will authenticate with the specific Google identity (e.g., bobbie@rocinante). While
authenticated, the user account has not been added to the local database.  Hence the command will fail with the output
similar to the following:

```console
Listening on port: 61918
Attempting to open the authorization page in your default browser.
If the browser does not open, you can manually open the following URL:

https://accounts.google.com/o/oauth2/auth?client_id=$$.apps.googleusercontent.com&redirect_uri=http%3A%2F%2Flocalhost%3A61918&response_type=code&scope=openid+profile+email&state=$$

Received authentication response.
Received token response.
Exception in thread "main" java.lang.RuntimeException: io.unitycatalog.client.ApiException: Error authenticating - {"error_code":"INVALID_ARGUMENT","details":[{"reason":"INVALID_ARGUMENT","metadata":{},"@type":"google.rpc.ErrorInfo"}],"stack_trace":null,"message":"User not allowed: bobbie@rocinante"}
    at io.unitycatalog.cli.UnityCatalogCli.main(UnityCatalogCli.java:168)
Caused by: io.unitycatalog.client.ApiException: Error authenticating - {"error_code":"INVALID_ARGUMENT","details":[{"reason":"INVALID_ARGUMENT","metadata":{},"@type":"google.rpc.ErrorInfo"}],"stack_trace":null,"message":"User not allowed: bobbie@rocinante"}
    at io.unitycatalog.cli.AuthCli.doExchange(AuthCli.java:102)
    at io.unitycatalog.cli.AuthCli.login(AuthCli.java:62)
    at io.unitycatalog.cli.AuthCli.handle(AuthCli.java:46)
    at io.unitycatalog.cli.UnityCatalogCli.main(UnityCatalogCli.java:124)
```

!!! warning
    Note, `bobbie@rocinante` is not a real Google Identity account, please replace this with your own.

### Add user account to the local database

To fix this error, let’s start by adding your user account to the UC local database. Use the CLI with the admin token
to add your account to the local database.

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" user create --name "Bobbie Draper" --email bobbie@rocinante
```

### Try to log in with your user account

Now use the CLI to authenticate and gain an access token using the account that has been created.

```sh
bin/uc auth login --output jsonPretty
```

Similar to the previous steps, your browser will open and you will authenticate with the specific Google identity
(e.g., `bobbie@rocinante`). This time it should succeed provided the Google Identity you are authenticating with is the
same one authorized in the Unity Catalog local database. The output should be similar to the following

```console
Listening on port: 51798
Attempting to open the authorization page in your default browser.
If the browser does not open, you can manually open the following URL:

https://accounts.google.com/o/oauth2/auth?client_id=$$.apps.googleusercontent.com&redirect_uri=http%3A%2F%2Flocalhost%3A51798&response_type=code&scope=openid+profile+email&state=$$

Received authentication response.
Received token response.
{
  "access_token" : "exJ...N8zt$w"
}
```

Save the returned token in an environment variable for later

```sh
export token='exJ...N8zt$w'
```

### Try to list catalogs with your user account

Note, that while we have authenticated (with Google Identity) your account with an authorized user in the local
database, that user does not yet have any permissions. Thus if one tries to list catalogs, an unauthenticated user will
fail, your user account will return nothing (as it does not have permission to list), and the admin account will
succeed.

```sh
# Fails as the user is UNAUTHENTICATED
bin/uc catalog list

# Returns nothing
bin/uc --auth_token $token catalog list

# Succeeds
bin/uc --auth_token "$(bin/uc-admin-token)" catalog list
```

But if you were to add `USE CATALOG` permission to your user account

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" permission create  --securable_type catalog --name unity --privilege 'USE CATALOG' --principal bobbie@rocinante 
```

then the following command would work.

```sh
# Succeeds
bin/uc --auth_token $token catalog list
```

### Try creating a catalog with your user account

The following command will initially **fail** as your user account does not have permissions to create a catalog.

```sh
bin/uc --auth_token $token catalog create --name myfirstcatalog
```

Thus, let’s provide your account with the necessary permissions.

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" permission create --securable_type metastore --name metastore --privilege "CREATE CATALOG" --principal bobbie@rocinante
```

With the permission set, the preceding command will succeed because your user account has the `CREATE CATALOG`
permissions.

### Try to access your table using DuckDB

First, let’s give our user account (`bobbie@rocinante`) `USE CATALOG`, `USE SCHEMA`, and `SELECT` permissions.
Notice how we’re providing access using the three-part naming convention of *catalog, schema, and table*. As we provide
each level of permissions, we progress down the three parts.

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" permission create --securable_type catalog --name unity --privilege "USE CATALOG" --principal bobbie@rocinante 
bin/uc --auth_token "$(bin/uc-admin-token)" permission create --securable_type schema --name unity.default --privilege "USE SCHEMA" --principal bobbie@rocinante
bin/uc --auth_token "$(bin/uc-admin-token)" permission create --securable_type table --name unity.default.numbers --privilege "SELECT" --principal bobbie@rocinante
```

Then start a new DuckDB session.

```sh
duckdb
```

Within the `duckdb` session, let’s query the `unity.default.numbers` table. Note the `CREATE SECRET` statement uses
the auth\_token (`$token`) thus please fill the `TOKEN` field in with your saved `$token` value.

```sql
install uc_catalog from core_nightly;
load uc_catalog;
install delta;
load delta;

CREATE SECRET (
      TYPE UC,
      TOKEN 'exJ...N8zt$w',
      ENDPOINT 'http://127.0.0.1:8080',
      AWS_REGION 'us-east-2'
 );

ATTACH 'unity' AS unity (TYPE UC_CATALOG);

SHOW ALL TABLES;
SELECT * from unity.default.numbers;
```

## Table credential permissions

With authorization enabled, Unity Catalog and Delta credential requests for existing tables
require the permissions below. Iceberg uses the same read checks before returning credentials
from `loadTable` or `loadCredentials`.

| Object | Required to read |
| --- | --- |
| Containing catalog | `USE CATALOG` or catalog ownership |
| Containing schema | `USE SCHEMA` or schema ownership |
| Table | `SELECT` or table ownership |

The caller must meet all three rows. `SELECT` inherited from a catalog or schema is valid.
Metastore administration, parent ownership, or `MODIFY` alone does not meet these requirements.
Read/write credentials also require `MODIFY` or table ownership. Iceberg credentials for UniForm
tables remain read-only.

Iceberg `loadTable` returns metadata to callers with metadata access. Credentials and their
refresh endpoint are included only when the caller has read access. `loadCredentials` rejects
requests without read access.

`READ METADATA` alone does not permit table credentials.

Temporary path credentials are refused for a path at, under or above a managed table's location,
whoever asks, the table owner included. Use table credentials for managed tables.

## Spark and Java client authentication types

The Java and Spark clients always construct a token provider (`TokenProvider.create`).
`type` is required (`static`, `oauth`, or a custom class name). Omitting it fails with
`Required configuration key 'type' is missing or empty. Must be 'static',
'oauth', or a fully qualified TokenProvider class name.`

Key names differ by client:

- **Java** (`TokenProvider.create`): `type` and `token` (not `auth.type` / `auth.token`).
- **Spark** (`AuthConfigUtils.buildAuthConfigs`): catalog properties `auth.type` and
  `auth.token`, which are stripped to `type` and `token` before `TokenProvider.create`.
  A present legacy `spark.sql.catalog.<name>.token` key (including empty) is mapped to
  `type=static`. Do not set both `token` and `auth.token`.

| Server | Client |
| --- | --- |
| `server.authorization=disable` (default) | Java: `type=static` with `token=""`. Spark: legacy `token=""` (`export UC_TOKEN=`), or `auth.type=static` with `auth.token=""`. The client may send `Authorization: Bearer ` with an empty token; the server ignores it. |
| `server.authorization=enable`, `server.authentication.type=internal` (default) | The server accepts only its own tokens. Java: `type=static` with a real Unity Catalog token. Spark: the same keys under the `auth.` prefix, or a non-empty legacy `token`. `type=oauth` sends the identity provider's token as is, which this mode refuses with 403 unless `oauth.exchangeForUcToken=true` (deprecated, see [Exchanging the OAuth token for a Unity Catalog token](#exchanging-the-oauth-token-for-a-unity-catalog-token)). |
| `server.authorization=enable`, `server.authentication.type=external` | The server accepts the identity provider's token (see [External authentication mode](#external-authentication-mode)). Java: `type=oauth` with `oauth.uri`, `oauth.clientId`, and `oauth.clientSecret`. Spark: the same keys under the `auth.` prefix. `oauth.exchangeForUcToken` is deprecated here. See the sections below. |

Spark maps a present `token` catalog property to `type=static` even when the value is empty.
Hive JDBC / Beeline URLs that omit empty query parameters cannot express an empty token;
use `auth.type=static` with a dummy non-empty `auth.token` against an auth-disabled server,
or the legacy `token` property if the URL keeps it, or configure Spark with `--conf` instead.

## Using Spark with a User Token

Now that you have enabled Google Authentication for your UC instance, any unauthenticated clients such as a spark-sql
shell without using an identity token will fail.  For example, if you were to run the `SHOW SCHEMA` step in the
[working with Unity Catalog Tables with Spark](../integrations/unity-catalog-spark.md) using the unauthenticated
spark-sql command, you would get the following error.

```console
spark-sql ()> SHOW SCHEMAS;
24/09/25 15:36:28 ERROR SparkSQLDriver: Failed in [SHOW SCHEMAS]
io.unitycatalog.client.ApiException: listSchemas call failed with: 401 - {"error_code":"UNAUTHENTICATED","details":[{"reason":"UNAUTHENTICATED","metadata":{},"@type":"google.rpc.ErrorInfo"}],"stack_trace":null,"message":"No authorization found."}
    at io.unitycatalog.client.api.SchemasApi.getApiException(SchemasApi.java:77)
    at io.unitycatalog.client.api.SchemasApi.listSchemasWithHttpInfo(SchemasApi.java:358)
```

To solve this issue, ensure that the configuration spark.sql.catalog.unity.token is populated  such as using the
`$token` environment variable that you had set in the [try to log in with your user account](#try-to-log-in-with-your-user-account)
step.

```sh
export CATALOG_NAME=unity
export UC_URI=http://localhost:8080
export UC_TOKEN=$token

bin/spark-sql --name "local-uc-test" \
    --master "local[*]" \
    --packages "io.delta:delta-spark_4.2_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.2_2.13:0.8.0" \
    --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
    --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
    --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
    --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
    --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
    --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
```

With this set, now you can continue your [Using Spark SQL to query Unity Catalog schemas and tables](../integrations/unity-catalog-spark.md#using-spark-sql-to-query-unity-catalog-schemas-and-tables)
and [Running CRUD Operations on a Unity Catalog table](../integrations/unity-catalog-spark.md#running-crud-operations-on-a-unity-catalog-table)
steps with Spark as an authenticated client to UC.

## Using OAuth Client Credentials

Java clients that use the OAuth token provider request the `all-apis` scope by default. If your
Identity Provider expects a different scope, configure it with `oauth.scope`. The client passes the
configured scope to the Identity Provider's token endpoint; Unity Catalog does not define or
interpret it. Follow the scope format required by your Identity Provider and resource server.

For example, Microsoft Entra ID Java client configuration can include:

```java
Map<String, String> configs = Map.of(
    "type", "oauth",
    "oauth.uri", "https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/token",
    "oauth.clientId", "<client ID>",
    "oauth.clientSecret", "<client secret>",
    "oauth.scope", "<resource-application-id-uri>/.default");
```

Spark catalog configuration uses the same key with the catalog auth prefix:

```sh
--conf "spark.sql.catalog.<catalog_name>.auth.type=oauth" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.uri=https://login.microsoftonline.com/<tenant-id>/oauth2/v2.0/token" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.clientId=<client ID>" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.clientSecret=<client secret>" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.scope=<resource-application-id-uri>/.default"
```

The value can contain one or more space-separated scopes defined by the Identity Provider. For
Microsoft Entra ID, a resource's default scope typically has the form
`<resource-application-id-uri>/.default`.

To send no scope at all, set `oauth.scope` to an empty value. Use this when your Identity Provider
rejects `all-apis` with `invalid_scope` and you want its defaults rather than naming a scope. OAuth
makes the scope optional for client credentials ([RFC 6749, section
3.3](https://datatracker.ietf.org/doc/html/rfc6749#section-3.3)): the Identity Provider then either
applies its own default scopes (for example Amazon Cognito grants all the scopes the app client is
allowed) or rejects the request as having no scope, so check how yours behaves.

- An unset `oauth.scope` still sends `all-apis`.
- An empty or whitespace-only value sends no scope. An empty value, for example from an unset
  template variable, used to fail at setup.

```java
Map<String, String> configs = Map.of(
    "type", "oauth",
    "oauth.uri", "<identity provider token endpoint>",
    "oauth.clientId", "<client ID>",
    "oauth.clientSecret", "<client secret>",
    "oauth.scope", "");
```

```sh
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.scope="
```

The provider caches the token and renews it shortly before it expires. It takes the expiry from the
token response's `expires_in`, or, when the Identity Provider omits it, from the token's own `exp`
claim if the token is a JWT. A token with neither is used for one request only, so every request
fetches a new token; the provider logs a warning the first time.

### Exchanging the OAuth token for a Unity Catalog token

!!! warning "Deprecated"
    `oauth.exchangeForUcToken` and `catalogUri` are deprecated, and the provider logs a warning when
    the flag is `true`. A server with `server.authentication.type=external` accepts the Identity
    Provider's token as is, so no exchange is needed. This holds only for a token that carries the claim the
    block's `subject-claim` reads and whose `aud` contains the block's `audience`. A client whose tokens do not,
    such as a machine token without `sub` under `subject-claim=SUB`, or one with a per-client or per-tenant `aud`,
    cannot migrate yet: it keeps `oauth.exchangeForUcToken`, and against an `external`-mode server the server
    keeps `server.authentication.external.accept-internal-tokens=true`. A machine token without an `email`
    claim also needs a user whose `externalId` is the `subject-claim` value, while the exchange finds the user by
    the client id. See [Migrating off the exchange](#migrating-off-the-exchange).

By default the OAuth token provider sends the Identity Provider's token to Unity Catalog as is.
The Unity Catalog server only accepts tokens it issued itself on API calls in internal mode (the default), so
against a Unity Catalog server with authorization enabled, set `oauth.exchangeForUcToken=true`. The provider then
exchanges the Identity Provider's token at the server's token exchange endpoint
(`<catalogUri>/api/1.0/unity-control/auth/tokens`, see
[Programmatic exchange](#programmatic-exchange-service-principals)) and caches and renews the
Unity Catalog token instead.

The exchange requires `server.authorization=enable`; otherwise the endpoint rejects it with
"Authorization is disabled". The server must also allow the token's issuer and audience. It then
picks an enabled Unity Catalog user from the token's claims:

- If the token has an `email` claim, the user with that email; failing that, the user whose
  `externalId` matches the token's `azp` (or `client_id`).
- Otherwise, the user whose `externalId` matches `azp` (or `client_id`); failing that, the user
  whose email is the token's `sub`.

So if your Identity Provider puts an `email` claim in client-credentials tokens and a user has that
email, that user is chosen even if another user's `externalId` matches the client ID.

The exchange endpoint is derived from the catalog URI, set with the `catalogUri` key. Spark takes
it from the catalog `uri` option:

```sh
--conf "spark.sql.catalog.<catalog_name>.uri=https://uc.example.com" \
--conf "spark.sql.catalog.<catalog_name>.auth.type=oauth" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.uri=<identity provider token endpoint>" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.clientId=<client ID>" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.clientSecret=<client secret>" \
--conf "spark.sql.catalog.<catalog_name>.auth.oauth.exchangeForUcToken=true"
```

!!! note "Catalog-managed Delta tables"
    With Delta releases that don't include
    [delta-io/delta#7951](https://github.com/delta-io/delta/pull/7951), the Delta commit
    coordinator and server-side planning build their own token provider from the Spark
    configuration and do not get the catalog `uri`. For catalog-managed tables, also set
    `auth.catalogUri` to the same value as `uri`:

    ```sh
    --conf "spark.sql.catalog.<catalog_name>.auth.catalogUri=https://uc.example.com"
    ```

    Unity Catalog itself ignores this key and always uses `uri`. It is no longer needed once Delta
    includes that change (tracked in
    [#2074](https://github.com/unitycatalog/unitycatalog/issues/2074)).

Java clients set `catalogUri` themselves:

```java
Map<String, String> configs = Map.of(
    "type", "oauth",
    "catalogUri", "https://uc.example.com",
    "oauth.uri", "<identity provider token endpoint>",
    "oauth.clientId", "<client ID>",
    "oauth.clientSecret", "<client secret>",
    "oauth.exchangeForUcToken", "true");
```

#### Migrating off the exchange

To move clients from the exchange to the Identity Provider's token one client at a time:

1. Set `server.authentication.type=external` and `server.authentication.external.accept-internal-tokens=true`
   (see [External authentication mode](#external-authentication-mode)). The exchange keeps working and the
   Identity Provider's token is accepted too.
2. Move each engine to plain `type=oauth` (drop `oauth.exchangeForUcToken` and `catalogUri`). Before you drop it
   for a client, check that its request with the Identity Provider's token succeeds as the same Unity Catalog
   user as through the exchange. The two find the user differently for a token without an `email` claim: the
   exchange uses the client id (`azp` or `client_id`) as the `externalId`, while a direct request uses the value
   of the claim `subject-claim` reads (`sub` with `SUB`, `oid` with `ENTRA`, `cid` with `OKTA`) and gets 401
   when no unlinked user has that `externalId`. Set the machine user's `externalId` to that value first.
3. Turn `accept-internal-tokens` back to `false` only when no client needs the exchange any more. `bin/uc auth
   login` and the web sign-in still call `POST /auth/tokens`, which returns 501 once the setting is `false`, so
   keep it `true` while people sign in through them. While a client remains whose tokens the server cannot
   accept directly (no claim for the block's `subject-claim`, or an `aud` other than the block's `audience`),
   keep `accept-internal-tokens=true` and the client's `oauth.exchangeForUcToken`.

### Sharing OAuth tokens across clients

The Java client shares one OAuth token provider JVM-wide for each auth configuration, so callers
that build a new client for every operation, such as Delta's commit coordinator for catalog-managed
tables, reuse its cached token instead of requesting a new one each time. This keeps the number of
active tokens low for Identity Providers that limit them per client.

Configurations that differ in any entry, such as the client secret, get separate providers, so
different clients never share a token and a rotated secret gets a new provider. Up to 100 providers
are kept, and the least recently used one is dropped beyond that; set the JVM system property
`unitycatalog.oauth.tokenProviders.cache.maxSize` to change the limit.

Only one caller renews a provider's token at a time. While the current token is still valid, other
callers keep using it instead of waiting. If renewing fails, the provider keeps using the current
token, logs a warning, and tries again after 5 seconds. Callers only wait for a renewal, and only
see its failure, once the token has expired.

## Using Google Identity with Unity Catalog UI

We previously configured Google as the Identity Provider and configured UC Server settings for CLI access. However, we
can also apply this authentication and authorization to the Unity Catalog UI.

### Configure and restart the Unity Catalog UI

First, you will need to edit the `ui/.env` file to enable Google Auth and add the Google Client ID that you created
when you - in this example - previously [configured Google as the Identity Provider](./google-auth.md).

```sh
REACT_APP_GOOGLE_AUTH_ENABLED=true
REACT_APP_GOOGLE_CLIENT_ID=<Client ID provided earlier>
```

If you have not already done so, restart the UI.

```sh
cd ui
bun install
bun run start
```

This will open a new browser window with your identity provider login (e.g., Google Identity).

![UC Google Auth Browser Window](../assets/images/uc_googleauth-browser-window.png)

Upon authentication, you will be able to view your Unity Catalog data and AI assets including the catalog
(`myfirstcatalog`) you recently created in the [try creating a catalog with your account](#try-creating-a-catalog-with-your-user-account)
step.  

![UC Google Auth UI](../assets/images/uc_googleauth-ui.png)

## [Optional] Understanding Server and UI authentication

Unity Catalog requires both the server and the UI to be authenticated \- in this case using Google Identity. If either
or both are disabled, it will result in the following expected errors.

### Disabling Server authentication, UI authenticated is enabled

Modify the `server.properties` file to disable the server authentication by changing server.authorization to disabled.

```sh
server.authorization=disable
```

Restarting your UC server (i.e., `bin/start-uc-server`) and UI (i.e., `bun run start`) will open a new browser window
with the Google Auth login but fail with the following login failed error.

![UC Google Auth UI Enabled Server Disabled](../assets/images/uc_googleauth_ui-enabled_server-disabled.png)

### Enabling server authentication, UI authentication is disabled

Let’s go the other way and enable server authentication and disable UI authentication. Modify `server.properties` so
it is now enabled

```sh
server.authorization=enable
```

and edit `ui/.env` file so the UI authentication is disabled.

```sh
REACT_APP_GOOGLE_AUTH_ENABLED=false
REACT_APP_GOOGLE_CLIENT_ID=
```

Restarting your UC server (i.e., `bin/start-uc-server`)  and UI (i.e., `bun run start`) will open a new browser window
with the Google Auth login. You will successfully log into the UI but fail to show any Unity Catalog assets as the UI
is not authenticated to query those assets.

![UC Google Auth UI Disabled Server Enabled](../assets/images/uc_googleauth_ui-disabled_server-enabled.png)

### Disable both server and authentication

Finally, let’s disable both server and UI authentication by modifying the `server.properties`

```sh
server.authorization=disable
```

and the `ui/.env` file so both are disabled.

```sh
REACT_APP_GOOGLE_AUTH_ENABLED=false
REACT_APP_GOOGLE_CLIENT_ID=
```

Restarting your UC server (i.e., `bin/start-uc-server`) and UI (i.e., `bun run start`) will open a new browser window
with the Google Auth login. In this case, there will be **no profile menu nor any login screen** but you will be able
to see your UC assets.
