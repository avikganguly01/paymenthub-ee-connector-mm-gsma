# paymenthub-ee-connector-mm-gsma

A Payment Hub EE connector that talks to mobile money providers using the GSMA Mobile Money API.

[![License](https://img.shields.io/badge/License-MPL--2.0-blue.svg)](LICENSE)

## What it does

- Has channel make money transfers and deposits to mobile money accounts.
- Sends bills, links, mandates, quotes, reversals and authorization codes to the provider through the GSMA Mobile Money
  API.
- Gets an OAuth access token from the provider and reuses it until it expires.
- Checks the state of a transaction and tracks it with correlation IDs.
- `checkAccountStatus` asks nobody and reports every account as found.
- Handles provider callbacks and reports the result back into the payment flow.
- Runs as Zeebe workers so the steps fit into a Camunda/Zeebe business process.

## How it fits into Payment Hub EE

Payment Hub EE runs payment flows as Zeebe (Camunda) workflows. This connector is the piece that
speaks to GSMA mobile money operators. When a workflow reaches a step that needs a mobile money
action, a Zeebe worker in this connector picks up the job, calls the operator's GSMA API or, for a
transfer or a deposit, channel, and returns the outcome to the workflow so it can move on.

## Tech stack

- Java 21
- Spring Boot 3.4
- Spring MVC for the REST paths, Spring `RestClient` for outgoing calls
- Zeebe (Camunda) job workers
- Gradle build
- Depends on `paymenthub-ee-bom` (version management) and `paymenthub-ee-core` (shared connector code)

## Before you upgrade

Set these three. The connector does not start while one is missing or empty.

| Environment variable | Setting |
|---|---|
| `CAMEL_HOST` | `camel.host` |
| `GSMA_AUTH_CLIENT_KEY` | `gsma.auth.client-key` |
| `GSMA_AUTH_CLIENT_SECRET` | `gsma.auth.client-secret` |

Let open payments finish, and stop every old copy before you start the first new one, because the two versions don't
share callback addresses or IDs.

If you set `ZEEBE_CLIENT_TTL` or `CAMEL_SERVER_PORT`, see "Settings": the first must be above 5 minutes, and the port
is now set with `PORT`.

The provider's certificate is always checked. See "Certificates".

## Upgrade channel first

Upgrade `paymenthub-ee-connector-channel` before this connector. This connector sends a deposit again when the answer
was unclear, with the same `X-CorrelationID`. That is safe only if channel recognises the repeat. Keep channel's check
for repeats on (`redis.idempotency.enabled`). With `redis.idempotency.store=memory`, a restart of channel forgets the
IDs. With `security.jws.enable=true` channel checks no repeats: see "Repeating a request" in its README.

## How a step fails

`sendTimeoutChannel`, `sendFailureChannel` and `sendConfirmationChannel` do nothing but complete their job. The other
job workers follow core's
[How a step fails](https://github.com/avikganguly01/paymenthub-ee-core/blob/lite/README.md#how-a-step-fails): three
tries in all, 10 and then 60 seconds apart.

- Steps that move money: `initiateTransfer`, `initiateIntTransfer`, `initiatePayeeDeposit`, `billsPayment`,
  `createAccountLink` and `createDebitMandate`. If nobody knows the result after the last try, the job stops for a
  person.
- `quote-gsma-payer`, `transactionResponse`, `validateBill` and `checkAccountStatus` report a failure to the workflow
  after the last try.
- `transactionState` and `payeeProcess` have no failure branch: after the last try the job stops for a person.

## What a person does with a stopped job

For a deposit, a bill, a link or a mandate, read the incident first. The `X-CorrelationID` is the transaction ID.

### A deposit

This is for `initiateTransfer`, `initiateIntTransfer` and `initiatePayeeDeposit`.

1. Look for a payment with that ID in ops-app.
2. If there is none, retry the job in Operate. After a 5xx or a 406, channel answers 409 to the same ID for 24 hours,
   so a retry can't get through before then.
3. If there is a payment, don't retry. Finish the process instance by hand, according to what became of the payment.

An incident that says to compare both in ops-app means that the workflow may have heard "failed" about a deposit that
started afterwards. Don't retry it.

### A bill, a link or a mandate

This is for `billsPayment`, `createAccountLink` and `createDebitMandate`. Retry the job in Operate. It sends the same
`X-CorrelationID`, and if the provider calls that a duplicate, the connector asks for the result of the first request.
If the retry stops too, ask the provider about that ID before you finish the instance by hand.

## Known limits

- `transactionState` finds nothing, because channel has no `/channel/requeststates/{id}`.
- A workflow that hears no result in time, for example because a callback doesn't come, ends in its timeout branch. If
  the payer's money is held by then, it stays held until someone releases it.

## Settings

Any setting can also be set as an environment variable, for example `CAMEL_HOST` for `camel.host`.

| Setting | Default | What it is |
|---|---|---|
| `server.port` (`PORT`) | 5000 | the port of the paths below |
| `management.server.port` | 8080 | health: `/actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness` |
| `camel.host` | none, set it | the address under which the provider reaches this connector for its callbacks, without a slash at the end |
| `camel.disable-ssl` | `true` | `true`: calls to channel accept any certificate, and a warning at startup says so |
| `gsma.auth.host` | the GSMA sandbox | where to get the access token |
| `gsma.auth.client-key`, `gsma.auth.client-secret` | none, set them | the credentials for the access token |
| `gsma.api.host` | the GSMA simulator | the provider's API |
| `gsma.api.account` | `/accounts` | the path of accounts below `gsma.api.host` |
| `gsma.api.channel` | `https://paymenthub-ee-connector-channel:8443` | channel |
| `zeebe.broker.contactpoint` | `127.0.0.1:26500` | Zeebe |
| `zeebe.client.max-execution-threads` | 100 | threads for jobs |
| `zeebe.client.number-of-workers` | 15 | the threads are shared out among this many workers |
| `zeebe.client.ttl` | 900000 | how long Zeebe keeps a message, in milliseconds. Keep it above 5 minutes, the time of a job |

Calls to the provider and to channel ignore `http.proxyHost` and `javax.net.ssl.keyStore`. They wait 5 seconds to
connect and 30 seconds for an answer, and are not sent again or redirected.

## Certificates

The certificate of the token endpoint and of the provider's API is always checked. If it is signed by an authority of
your own, or by itself, add it to a copy of Java's trust store (the file `lib/security/cacerts` of the Java
installation, `/opt/java/openjdk/lib/security/cacerts` in our image) with `keytool -importcert`, and start the connector
with that copy:

    export JAVA_TOOL_OPTIONS="-Djavax.net.ssl.trustStore=/path/to/cacerts -Djavax.net.ssl.trustStorePassword=<password>"

Java writes this line to the log when it starts, so give the copy a password of its own. The certificate must be made out
to the host name in `gsma.auth.host` or `gsma.api.host`.

Channel's certificate is not checked while `camel.disable-ssl` is `true`, the default, because channel signs its own
inside a cluster. With `false` it is checked in the same way as the provider's.

## Paths

| Path | What it does | Served by |
|---|---|---|
| `GET /`, `POST /` | answers with a fixed text | `ProviderController` |
| `GET /account/authcode/{identifierType}/{identifier}` | has the provider make an authorization code | `ProviderController`, `AuthorizationCodeService` |
| `GET /account/bills/{identifierType}/{identifier}` | lists the bills of an account | `ProviderController`, `BillService` |
| `GET /account/billcompanies/{identifierType}/{identifier}` | lists the bill companies of an account | `ProviderController`, `BillService` |
| `POST /bills/payment` | pays a bill | `ProviderController`, `BillService` |
| `POST /links` | links two accounts | `ProviderController`, `LinkService` |
| `POST /account/debitmandate/{identifierType}/{identifier}` | creates a debit mandate | `ProviderController`, `MandateService` |
| `GET /transaction/reverse/{correlation}` | has the provider take a payment back | `ProviderController`, `ReversalService` |
| `PUT /bills/payment/callback/{id}` | the provider's callback for a bill payment | `CallbackController`, `BillService` |
| `PUT /links/callback/{id}` | the provider's callback for a link | `CallbackController`, `LinkService` |

The body of a request is read as JSON whatever its `Content-Type` says. A request whose address and headers are over 8 KB
together is answered with 400, and the log has nothing about it.

The `X-CorrelationID` of `POST /bills/payment` and `POST /links` is best a UUID. The provider's callback for an ID with
any other character than letters, digits, `-` and `_` (a `.` or a `/`, for example) is answered with 500, so the
provider repeats it. Of an ID with a `;`, only the part before it is read.

If the provider calls a bill payment a duplicate and has no result yet, `POST /bills/payment` answers 202 with the
provider's error object as its body. It means: accepted earlier, result later.

## About the provider

- One `X-CorrelationID` stands for one request.
- Bill, link and mandate requests of a workflow all send the transaction ID. A workflow of your own should use only one
  of the three: a second one gets the first one's result, or stops.
- A reversal that was refused needs a new `X-CorrelationID` to be asked for again.
- A link with a full address in an answer isn't followed.
- A provider without `/responses/{id}` (404) makes a refusal count as final.
- A callback for a bill or a link makes the connector ask the provider for the result at `/responses/{id}`. The workflow
  hears that result, not the one in the callback. While the provider has no clear result, the callback is answered
  with 503. A provider without `/responses/{id}` can't confirm anything: its accepted bills and links are never
  announced, and the workflow goes on as if no callback had come.
- Only the provider needs to reach the two callback paths. Close them to everybody else in your network or gateway.
- If the provider answers `/responses/{id}` with anything but 200 or 404, a refusal on the reversal or the
  authorization code path becomes a 500, because nobody knows what the first request did.
- A customer who declines (`RequestDeclined`, 401) counts as unclear. The job ends with a person.

## For those who extended this connector with Camel routes

The connector no longer uses Camel. A route or subclass of your own has to become a controller, service or job worker.

| Route | Replaced by |
|---|---|
| `direct:authorization-code-route`, `direct:get-authorization-code` | `AuthorizationCodeService` |
| `direct:bills-route-base`, `direct:bills-error-handler`, `direct:get-bills`, `direct:get-bills-companies`, `direct:bills-payment` | `BillService` |
| `direct:links-route`, `direct:create-link-async` | `LinkService` |
| `direct:debit-mandate-base`, `direct:create-debit-mandate` | `MandateService` |
| `direct:quote-route-base`, `direct:get-quote` | `QuoteService` |
| `direct:reversal-starter`, `direct:reversal-base-route`, `direct:commit-reversal` | `ReversalService` |
| `direct:transfer-route`, `direct:send-request-to-payee-route`, `direct:transaction-state-check`, `direct:transaction-state`, `direct:get-transaction-state-channel`, `direct:transaction-state-success`, `direct:transaction-state-error`, `direct:transaction-response-handler` | `TransferService`, `ChannelClient` |
| `direct:response-route`, `direct:link-object-success`, `direct:get-response-link`, `direct:get-link-object`, `direct:transaction-response-error` | `ProviderClient`, `TransactionResponseWorker` |
| `direct:get-access-token`, `direct:access-token-fetch`, `direct:access-token-save`, `direct:access-token-error` | `AccessTokens` |
| `direct:account-route` | `AccountWorkers` |
| `direct:account-success`, `direct:account-status-handler`, `direct:account-name-handler`, `direct:account-balance-handler`, `direct:account-error`, `direct:get-account-details` | nothing |
| `direct:create-link`, `direct:commit-transaction`, `direct:get-transaction-state` | nothing |

## Branches

- `dev` is the active development branch — all PRs should target `dev`.
- `main` holds released versions.

## Contributing

See [contributing.md](contributing.md), our [Code of Conduct](CODE_OF_CONDUCT.md) and the [security policy](security.md).
