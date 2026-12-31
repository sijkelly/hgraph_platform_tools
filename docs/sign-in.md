# Signing people in with a customer's identity provider

Nobody else can reach the API without this: until it is set up, the API answers only the computer it runs on.

With `AUTH_MODE=oidc` the API trusts nobody but the customer's identity provider: everyone signs in there, and the
API checks the token it issues. This has been tested end to end with **Keycloak 26.8**, through the real front end.
The steps for other providers below come from their documentation and **have not been tried**.

## What any provider must give

| What | Used for |
|---|---|
| An issuer URL, with a discovery document | `OIDC_ISSUER`, and `VITE_OIDC_ISSUER` in the front end. Must equal the token's `iss` exactly |
| An access token that is a signed JWT, with this API as its audience | `OIDC_AUDIENCE`. A token for another application is refused |
| A claim that names the person, and cannot be changed by them | `OIDC_USER_CLAIM` (default `sub`). The roles in the platform are given to this value |
| A public (single-page app) client using the authorization code flow with PKCE | `VITE_OIDC_CLIENT_ID`. Redirect URI `<front end>/auth/callback`; sign-out redirect URI `<front end>/`; the front end's origin allowed by CORS |
| Refresh tokens for that client | Without them people are signed out when their access token expires, and lose what they were typing |
| A confidential client with the client-credentials grant, for each AI agent | `OMS_TOKEN_URL`, `OMS_CLIENT_ID`, `OMS_CLIENT_SECRET` for the MCP server |

**Choosing the user claim.** It must be in the tokens of people *and* agents, and must never pass from one person to
another. `email` suits neither: agents have none, and some providers let people type in their own. The API refuses an
`email` the provider marks as unverified, but not every provider says so.

**Check it.** Sign in, or call `GET /api/v1/me` with a token. Someone with no role is shown their user ID, which is
what to put in the customer file or `hgraph-tools entitlements update`.

## Provider by provider

### Keycloak

- Access tokens do not name this API unless told to: add an **Audience** mapper to both clients with the value of
  `OIDC_AUDIENCE`.
- `OIDC_USER_CLAIM=preferred_username` works for people and agents (`service-account-<client ID>`), if the realm does
  not let people edit their username or register themselves. Otherwise keep `sub`.
- Set *Valid redirect URIs*, *Valid post logout redirect URIs* and *Web origins* on the front end's client.
- Access tokens last five minutes by default. That is fine, as the front end renews them.

### Microsoft Entra ID (not tried)

- Register the API as an application, expose a scope, and set `requestedAccessTokenVersion` to `2` in its manifest.
  Then `OIDC_ISSUER=https://login.microsoftonline.com/<directory ID>/v2.0`, and `OIDC_AUDIENCE` is the API's client ID.
- Use `OIDC_USER_CLAIM=oid`. `sub` differs from one application to the next, and Microsoft says not to authorise on
  `preferred_username`, because it can change.
- Register the front end with a redirect URI of type **Single-page application**. Its scope must name the API:
  `VITE_OIDC_SCOPE="openid profile offline_access api://<API client ID>/<scope>"`.
- Refresh tokens for a single-page application last 24 hours, so everyone signs in again once a day.
- For an agent, `OMS_TOKEN_SCOPE=api://<API client ID>/.default`.

### Okta (not tried)

- Use a *custom* authorization server, and set its audience to `OIDC_AUDIENCE`. Tokens from the org server are not
  meant to be checked by other APIs.
- Allow the *Refresh Token* grant on the front end's application, and add `offline_access` to `VITE_OIDC_SCOPE`.

### Auth0 (not tried)

- Create an API; its identifier is `OIDC_AUDIENCE`, and also `VITE_OIDC_AUDIENCE` and `OMS_TOKEN_AUDIENCE`. Without it
  the access token is not a JWT.
- Allow offline access on the API, and add `offline_access` to `VITE_OIDC_SCOPE`.

## How it behaves

- **A person leaves.** Remove their role (`hgraph-tools entitlements remove`) as well as disabling their account. A
  role is checked on every request, so that works at once. A disabled account keeps working here until its access
  token expires.
- **The provider changes its signing keys.** New ones are picked up within seconds. One it withdraws stops working
  within five minutes.
- **The provider is down.** People already signed in carry on until their tokens expire, for an hour at most. Nobody
  new can sign in.
- **Live updates.** A WebSocket is closed within a minute of its token expiring or its user losing their role. The
  front end connects again with a new token.
- **Signing out** also signs the person out of the provider, so the next one at a shared computer cannot carry on as
  them. With a company-wide provider that may sign them out of other applications too.

## Other products

The checking lives in `hgraph_sign_in/`, a package of its own that needs nothing else from this repository. The API
uses it, and so can any product we sell, installed alone:

```bash
pip install "hgraph-sign-in @ git+https://github.com/sijkelly/hgraph_platform_tools#subdirectory=hgraph_sign_in"
```

A product whose own server draws its pages, such as the position tool, uses `BrowserSignIn` from it. The company
registers that product at its provider as an ordinary **web application**, with a redirect URI and a sign-out redirect
URI, and the product is given `OIDC_ISSUER`, `OIDC_CLIENT_ID` and `OIDC_CLIENT_SECRET`. It takes `OIDC_USER_CLAIM`,
`OIDC_SCOPE`, `OIDC_JWKS_URL`, `OIDC_TENANT_CLAIM` and `TENANT_ID` too. Because one provider signs people in to all of
them, someone already signed in to one product does not type a password for the next.

- Tokens stay on the server. The browser only holds a random session ID.
- Every five minutes the provider is asked whether the person may still come in, if it gives refresh tokens. Many only
  do with `offline_access` in `OIDC_SCOPE`. Without one, a session lasts as long as its token.
- If the provider is down, people already signed in carry on for up to an hour.

## Try it locally

```bash
docker compose -f compose.keycloak.yaml up -d     # Keycloak on http://localhost:8180

AUTH_MODE=oidc OIDC_ISSUER=http://localhost:8180/realms/oms OIDC_AUDIENCE=oms-api \
    OIDC_USER_CLAIM=preferred_username hgraph-tools serve

# In hgraph_oms_ui
VITE_AUTH_MODE=sso VITE_OIDC_ISSUER=http://localhost:8180/realms/oms VITE_OIDC_CLIENT_ID=oms-ui npm run dev
```

Sign in as `sam.sales@example.com` or `terry.trader@example.com`, password `local-only`. They need roles, which
`hgraph-tools customer example` gives them. If the API runs in Docker it cannot reach `localhost:8180`: leave
`OIDC_ISSUER` as it is, and set
`OIDC_JWKS_URL=http://host.docker.internal:8180/realms/oms/protocol/openid-connect/certs`.
