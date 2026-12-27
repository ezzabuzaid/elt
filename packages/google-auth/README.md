# @eltjs/google-auth

Signs a user in to Google with OAuth, keeps the grant, and gives a client that sends requests to a Google API. This SDK knows nothing of elt. A grant holds a refresh token, which opens the account of the user until the user revokes it. Thus no failed request of its client shows a token (see [The errors are safe to log](#the-errors-are-safe-to-log)).

## Use it

```ts
import { GOOGLE_SEARCH_CONSOLE_SCOPE, googleSession } from '@eltjs/google-auth';

const requester = await googleSession({
  clientId: 'the client ID of a Desktop OAuth client',
  clientSecret: 'its client secret',
  scopes: [GOOGLE_SEARCH_CONSOLE_SCOPE],
  directory: '/Users/you/.config/my-app',
  clock: globalThis,
});
const { data } = await requester.request({
  url: 'https://searchconsole.googleapis.com/webmasters/v3/sites',
});
```

`googleSession` opens the browser for consent only when no stored grant covers the scopes, or when Google no longer accepts the stored one.

## Ask whether a sign-in is stored

```ts
import { storedGoogleGrant } from '@eltjs/google-auth';

const grant = await storedGoogleGrant({ clientId, scopes, directory });
```

| `kind`         | What the files hold                                                                  | What `googleSession` then does                                              |
| -------------- | ------------------------------------------------------------------------------------ | --------------------------------------------------------------------------- |
| `stored`       | A grant of this client that covers the scopes. `account` is the account of the user. | Sends it to Google. It asks for consent only when Google refuses the grant. |
| `fewer-scopes` | A grant of this client that does not cover all of the scopes.                        | Asks for consent.                                                           |
| `other-client` | A grant that a different OAuth client got.                                           | Asks for consent.                                                           |
| `none`         | No grant.                                                                            | Asks for consent.                                                           |

`storedGoogleGrant` looks at the files only: it sends Google nothing and opens no browser. Thus `stored` does not say that Google still accepts the grant: the user can have revoked it, or the client can be gone. Only `googleSession` finds that. When a file holds something that is not a grant, `storedGoogleGrant` rejects. When the selected grant file is gone, it removes the selection, as `googleSession` does, and gives `none`.

## Stop a sign-in

Give `googleSession` a `signal`. When it aborts, the session rejects at once with the reason of the signal, and the wait for the browser ends, so the process can end. It does not stop a request that Google already has. Thus, when the user gave the consent just before the stop, the grant is stored after the session rejected, unless the process ended first. The next `googleSession` then uses it.

## When Google says nothing

A network can keep a connection open and send nothing. No request of the client waits for that for ever:

| What Google does                                                                               | When the request fails                                                                                               |
| ---------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| It does not connect, does not answer, or stops in the middle of an answer that is not streamed | 120 s after the start of the try. An answer that is still arriving at that time fails too.                           |
| It stops in the middle of a streamed body, such as that of `download`                          | 120 s after the last part. The whole body can take any time, and the time in which the reader takes no part is free. |

The failure is a `GoogleUnreachableError` with the code `ETIMEDOUT`, and `googleFailureType` gives `transient` for it. The limit has no option. It is the `_DEFAULT_TIMEOUT` of [google-auth for Python](https://github.com/googleapis/google-auth-library-python/blob/2ea24b03436765fa3cf279ce148482ff6332136b/google/auth/transport/requests.py#L47).

The limit is for one try, so the retry of a request adds to it:

| Request                                                                   | Silent from the start                        | The longest time                                                                                                          |
| ------------------------------------------------------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| One with no retry                                                         | 120 s, one try                               | 120 s                                                                                                                     |
| One with `googleRetry`                                                    | 120 s, one try: a silence is not tried again | Five tries of 120 s and four waits of at most 60 s: 14 minutes. Google must refuse late four times, with a `Retry-After`. |
| The request for an access token, and each request with only `retry: true` | Three tries of 120 s: 6 minutes              | Four tries of 120 s: 8 minutes. Google must refuse late three times.                                                      |

A request can need an access token first, also in the middle of a read, when the old token expires. The time of the token request then comes before the time of the request.

A `signal` ends all of this for its caller at once, also the wait for the access token. It does not stop the token request itself, because other callers of the same client can wait at that time, and because the answer can bring a new refresh token that the store must get. The token request goes on alone, to its answer or its limit, and keeps the process alive until then, unless the process exits.

`getAccessToken`, `getRequestHeaders` and `GoogleGrantOpener.open` take no `signal`. To stop a wait for one of them, use `untilAborted` of `@zukhruf/async`.

`GoogleOAuthApp` takes the `clock` on which the limit runs, and `googleSession` gives it its own: an app gives `globalThis`.

## Errors

| Error                       | When                                                                                                                                                                                                                              | What the caller does                                                                             |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| `GoogleRefusalError`        | Google answered with an error. It has the `status`, the `code` of Google (`invalid_client`, `PERMISSION_DENIED`), the `reasons` of the API and the number of `attempts`.                                                          | Read `status` and `reasons`, or ask `googleFailureType`.                                         |
| `GoogleUnreachableError`    | No answer came from Google, for example when the computer is offline. It has the `code` of the system (`ECONNREFUSED`) and the number of `attempts`. It has no status.                                                            | Try again later.                                                                                 |
| `GoogleClientError`         | The client failed, not Google: a request could not be made, a callback of the request threw, or an answer, or the address that ends a sign-in, has nothing to use. The text is fixed words, the host and the name of the failure. | Correct the request, the callback or the proxy of the computer. After a sign-in, start it again. |
| `GoogleGrantRevokedError`   | `GoogleGrantOpener.open` found that Google no longer refreshes the grant. Its `cause` is the `GoogleRefusalError`. `googleSession` handles this error: it asks for consent again.                                                 | Ask the user to connect again.                                                                   |
| `GoogleGrantMissingError`   | The store has no grant under the `ref`.                                                                                                                                                                                           | Ask the user to connect.                                                                         |
| `OAuthCallbackTimeoutError` | The user did not complete the consent in time.                                                                                                                                                                                    | Start the sign-in again.                                                                         |
| `Error`                     | The user or Google refused the consent (`Google authorization failed: access_denied`), or the user did not allow every permission.                                                                                                | Ask the user to consent again.                                                                   |

A request that the caller stops rejects with the reason of its `signal`. This is also true for `googleSession`, for a wait of `googleRetry` and for a `download` whose body arrives. When the store fails to write a new refresh token, the request that got the token rejects with the error of the store. `GoogleGrantOpener.open` does this too, also when the answer with the new refresh token has no access token that can be used.

`The request to oauth2.googleapis.com failed: ERR_INVALID_URL` says that the address of the proxy is not a URL. Examine `HTTPS_PROXY` and `HTTP_PROXY`: a sign such as `#` in the password must be escaped (`%23`).

`statusOf`, `reasonsOf`, `messageOf`, `attemptsOf`, `isRateLimit` and `googleFailureType` read these errors. They also read the `GaxiosError` of a client that the host made itself. For such an error, `messageOf` gives the text of Google without a check.

### The errors are safe to log

You can print each error of this package with all its properties and causes, for example with `inspect(error, { depth: Infinity })`.

The client that this package gives is `GoogleGrantSession.client`, the requester of `googleSession` and the result of `GoogleOAuthApp.client`. A request can start at its `request`, `fetch`, `getAccessToken`, `getRequestHeaders`, `getToken`, `getTokenInfo`, `revokeToken` or `verifyIdToken`, at its `transporter`, or at `download`. Each failure of the request rejects with one of these:

- An error of this package, from the table above.
- The reason of the `signal` of the request.
- The host's own error: that of the store, of `onRotated`, or of an interceptor that the host adds for an accepted answer. For `download`, also the error of the file or of the connection, which holds no part of the request.

The rule fails closed: an error that the package does not recognize does not leave.

- **An error does not hold the request.** It has no configuration, headers or body of the request, and of the address only the name of the host. It does not keep the error of the HTTP client as its `cause`. gaxios hides some secrets in its own error: the client secret, the authorization header, the `grant_type`, the `assertion` and a `token` in the address. It shows a refresh token, an authorization code and a code verifier in clear text ([`defaultErrorRedactor`](https://github.com/googleapis/google-cloud-node-core/blob/main/packages/gaxios/src/common.ts)).
- **The message is the JSON error text of Google.** An answer that is not JSON, such as the page of a proxy, gives only its status: `Google answered 503.` Such a page can repeat the request.
- **A text of Google that repeats a credential of the request is not used.** The package looks for the credentials in the headers, the address and the body of the request, by the names that OAuth and API keys use, such as `refresh_token`. Then that text is left out; the status, and a code or reason that repeats nothing, stay. The search has [limits](#known-limits).
- **An error of a callback gives only its name.** When `shouldRetry`, `retryBackoff` or another callback of the request throws, the message is `The request to www.googleapis.com failed: RangeError`. A code or a name that does not look like one is not used.
- **A value that a request cannot carry is not in the error.** Such a value is an address or a proxy that is not a URL, or a header or a token with a line break.
- **A failure without an answer names the host and the code only:** `oauth2.googleapis.com did not answer: ENOTFOUND`.
- **An ID token that does not verify gives the check that failed, without the text of the token.** Only a token that is used too early or too late tells the user to check the clock.
- **A stored grant that is not JSON gives an error without the text of the file.**

### Known limits

The search for a credential in a text of Google does not find each one:

- It does not look for a credential below eight characters.
- It does not find a credential that the text repeats in another encoding, such as base64, in another case or without its first characters. It does find one that is percent-encoded or escaped for JSON.
- It reads only the headers and the query of the address, and a body that is a form or JSON. It does not read the path of the address, a `Buffer`, a `FormData` or a multipart body.
- It knows a credential by its name only, so it does not find one under a name that it does not know, such as `device_code`.

These calls of google-auth-library fail with an error of the library, because the library fails after the request or makes none, and nothing of this package runs there. The text is fixed and shows no value. No code in elt or context-compiler makes these calls:

- `client.getTokenInfo`, when Google answers 200 without the `scope` of the token: a `TypeError`, `Cannot read properties of undefined (reading 'split')`.
- `client.revokeCredentials`, when the client has no access token: `No access token to revoke.`
- `client.verifyIdToken`, with an empty ID token: `The verifyIdToken method requires an ID Token`.

`client.refreshAccessToken` always rejects with a `GoogleClientError`. The client gets its access token with only the scopes of the session, and the library's own refresh cannot ask for them. Use `client.getAccessToken`. It does not call a callback; the other methods give their callback the same error as the promise.

Some failures of a sign-in show only in the browser. When the OAuth client was deleted, Google shows `deleted_client` on its own page and does not call back, because a server must not redirect for a client that it does not know ([RFC 6749, section 4.1.2.1](https://www.rfc-editor.org/rfc/rfc6749#section-4.1.2.1)). The package cannot see this page. The same is true when the user closes the tab. `googleSession` then waits until its `signal` aborts or `timeoutMs` ends (5 minutes when you do not give it). When a grant of the deleted client is stored, the refresh fails with a `GoogleRefusalError`, and no browser opens.

### The log of google-auth-library is off

google-auth-library can log each request and each answer to stderr, with `GOOGLE_SDK_NODE_LOGGING`. Its log shows the tokens of a refresh and the refresh token of a revocation. The client of this package turns it off (`useAuthRequestParameters: false`), so the variable has no effect on it.

The same option adds two headers, which this client thus does not send: `x-goog-api-client`, and the `User-Agent` of the library. Google gets the `User-Agent` of the HTTP client, `node-fetch`. To send another one, put it in the headers of the request.

### The objects are safe to log

`inspect` and `JSON.stringify` show no secret of the client, the session, the grant, the store and the response of `client.request`. These values hold a secret as plain data, because the host stores them, sends them or decides with them. Do not log them:

| Value                                                                                                                                                                              | Secret                                                                                                |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `GoogleGrant.credential`                                                                                                                                                           | The refresh token.                                                                                    |
| `GoogleConsentTicket.flow` and `flow` of `GoogleOAuthApp.authorize`                                                                                                                | The code verifier of the sign-in.                                                                     |
| `idToken` of `GoogleOAuthApp.complete`                                                                                                                                             | The ID token.                                                                                         |
| `GoogleGrantSession.client.credentials`                                                                                                                                            | The access token.                                                                                     |
| What `client.getAccessToken()` and `client.getRequestHeaders()` return                                                                                                             | The access token.                                                                                     |
| What `client.getToken()` returns                                                                                                                                                   | The access token, the refresh token and the ID token.                                                 |
| The response of a request whose address holds a credential, and the error of its `text()` or `json()`                                                                              | The credential, in the address of the request. Put an API key in the header `x-goog-api-key` instead. |
| The response of `client.revokeToken()`                                                                                                                                             | The token, in the address of the request.                                                             |
| The credential that `GoogleGrantStore.write` and `onRotated` of `GoogleOAuthApp.client` get                                                                                        | The refresh token.                                                                                    |
| The address that `callback()` of `listenForCallback` returns                                                                                                                       | The authorization code.                                                                               |
| What each callback of a request gets: `shouldRetry`, `retryBackoff`, `onRetryAttempt`, `errorRedactor`, `adapter`, and an interceptor of `client.transporter`, also its `rejected` | The tokens of the request: it is the raw request or the raw error of the HTTP client.                 |
