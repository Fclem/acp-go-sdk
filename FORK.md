# Fork changes vs upstream

This repository is a fork of [`coder/acp-go-sdk`](https://github.com/coder/acp-go-sdk),
maintained for [Kandev](https://github.com/kdlbs/kandev). Its bindings are
generated from ACP schema 1.28.0, and it adds the changes below. Everything here
exists because Kandev needs behavior that upstream does not provide; keep this
file current when the fork's delta changes.

## Why the fork exists

Kandev talks to several ACP agents (Claude Code, Gemini, Cursor, and others) that
do not all track the latest ACP schema. Two of them, plus one Cursor-specific
protocol quirk, forced changes the upstream SDK rejects by design:

1. Cursor emits a non-standard `cursor/task` client request that upstream refuses
   because it is not underscore-prefixed.
1. Older agents still send pre-`v0.13.5` payloads (top-level `models`, the legacy
   `session/set_model` method) that upstream dropped.
1. Kandev needs a bounded inbound notification queue with a fail-fast overflow
   signal, which upstream does not expose.

## Changes

### 1. Vendor client-request extension seam (the primary reason for the fork)

Upstream only routes underscore-prefixed (`_`) methods to
`ExtensionMethodHandler`. Cursor sends `cursor/task`, so upstream returns
`method not found` and Cursor's subagent turn ends with no feedback.

The fork widens the seam **for inbound client requests only**:
`ClientSideConnection.handleWithExtensions` now falls through to the client's
`HandleExtensionMethod` for any method that is not a known protocol method, as long
as it is a real inbound request. This is scoped deliberately:

- Only the **client** side is widened; the agent side still requires `_`.
- Only **requests** are delegated; vendor **notifications** are not routed to the
  extension handler.
- **Outbound** `CallExtension` / `NotifyExtension` still reject non-underscore
  names via `validateExtensionMethodName`.

Supporting pieces:

- `ClientSideConnection.isKnownMethod(method)` is generated into `client_gen.go`
  by `cmd/generate` (see `cmd/generate/internal/emit/dispatch.go`). It is
  reproducible by `make version` and must not be hand-edited.
- `acp.IsInboundRequest(ctx)` gates the fallback to inbound requests.

Files: `extensions.go`, `connection.go`, `client_gen.go`,
`cmd/generate/internal/emit/dispatch.go`. Tests:
`TestExtensionMethods_*` in `acp_test.go`.

### 2. Legacy agent compatibility shims

Hand-written in `types_legacy.go` (with `types_legacy_test.go`):

- `LegacyModels` / `LegacyModelInfo`: read-only parsing of the pre-`v0.13.5`
  top-level `models` payload on new, load, resume, and fork responses.
- `LegacyAgentMethodSessionSetModel` (`"session/set_model"`),
  `UnstableSetSessionModelRequest` / `UnstableSetSessionModelResponse`, and
  `ClientSideConnection.UnstableSetSessionModel(...)`: legacy model-selection
  wire method for unmigrated agents.

The generated `AuthMethodId`, `MessageId`, `TerminalId`, `DeleteSessionRequest`,
and `DeleteSessionResponse` types retain their existing names.

### 3. Bounded inbound notification queue

In `connection.go`:

- `WithMaxQueuedNotifications(n)`: `ConnectionOption` to cap the inbound
  notification queue on both `NewClientSideConnection` and
  `NewAgentSideConnection`.
- `ErrNotificationQueueOverflow`: exported sentinel returned when the queue
  overflows, so the connection fails fast instead of growing unbounded.

Tests: `TestConnectionFailsFastOnNotificationQueueOverflow*` in `acp_test.go`.

### 4. Byte-bounded inbound notification buffering

Size-only limits do not bound memory: one `session/update` may carry tens of
MiB of `rawOutput`. `connection.go` adds a second, independent bound:

- `WithMaxQueuedNotificationBytes(n int64)`: cap the sum of the encoded
  `params` sizes accepted by `receive` but not yet handled. Zero (the default)
  keeps the previous unbounded-by-bytes behavior.
- At the bound, `receive` waits on the existing `notifyCond` instead of
  reading the next line, so the operating-system pipe applies backpressure to
  the peer. `processNotifications` releases the charge after its handler
  returns. The count-overflow fail-fast path and delivery order are unchanged.
- One notification larger than the budget is admitted when nothing else is
  charged, so a valid large frame still makes progress.
- `InboundMessageBytes(ctx)` reports the encoded params size to the handler,
  next to `IsInboundRequest(ctx)`. Adapters use it to bound their own
  hand-off queues with the same measure.

A paused receiver resumes when its handler drains the queue, so an adapter
whose handler returns promptly on shutdown also releases the reader. Tests:
`TestConnectionPausesReceiveAtNotificationByteBudget`,
`TestConnectionByteBudgetAdmitsOversizedAlone`,
`TestConnectionByteBudgetWaiterReleasedOnClose`, and
`TestInboundMessageBytesReportsParamsSize` in `connection_queue_test.go`.

### 5. Large JSON-RPC lines and peer-disconnect signal

In `connection.go` / `errors.go`:

- The inbound receive loop uses a chunked line reader with a 64 MiB per-frame
  cap (upstream's `bufio.Scanner` path capped frames at 10 MiB, which dropped the
  connection when an agent emitted a large `session/update`, for example a big
  diff).
- `ErrPeerDisconnected` is exported and request errors wrap it, so callers can
  use `errors.Is(err, ErrPeerDisconnected)`.

### 6. Remote response provenance for request errors

In `errors.go` / `connection.go`:

- `(*RequestError).IsRemoteResponse()` reports whether the error was decoded
  from an accepted error envelope for a request this connection issued.
- The marker is an unexported, nonserialized field set only in
  `Connection.handleResponse`, for a correlated request id and an error-only
  envelope. Local constructors, send failures, decode failures, expired
  contexts, peer disconnects, unmatched replies, and contradictory
  error/result envelopes leave it false.
- Wire bytes are unchanged; no JSON field can set the marker.

Kandev uses this to decide that a failed `session/prompt` came from the agent
rather than from the local transport. Tests: `TestRemoteRequestErrorOrigin`,
`TestLocalRequestErrorOrigin`,
`TestRequestErrorOriginIgnoresUncorrelatedEnvelopes`, and
`TestRequestErrorOriginNotOnWire` in `errors_origin_test.go`.

### 7. Schema 1.28 bindings and generator compatibility

- The stable and unstable Go bindings are regenerated from ACP schema 1.28.0
  (see `schema/version`, `sdk/version`).
- The generator was taught the fork's compatibility fields, so a plain
  `make version` reproduces them (see below).
- Elicitation is optional through `ClientElicitation`. Existing `Client`
  implementations have no new required methods. Deprecated elicitation aliases,
  connection methods, constructors, and handler dispatch remain available.

The schema update removes upstream NES/document and `env_var` experiments.
MCP-over-ACP uses the new request-scoped wire format. These changes are separate
from the fork compatibility shims listed here. README.md describes their migration.

### 8. Client extension notifications

Clients can implement `ExtensionNotificationHandler` to receive agent notifications
whose method names start with `_`. Other vendor notification names do not reach
that handler. Known protocol methods retain their normal dispatch.

Files: `extensions.go`. Tests: `TestExtensionNotifications_*` in `acp_test.go`.

### 9. Notification ordering and cancellation backports

The connection retains sequential notification processing and response-scoped
notification barriers. Requests wait for notifications that precede their response.
Later notifications do not delay an earlier response. Nested requests remain supported.

Cancellation retains canonical JSON-RPC ID lookup, bounded cancellation queues,
and distinct timeout, cancellation, and peer-disconnect errors.

Tests: `connection_notification_barrier_test.go`, `connection_cancel_test.go`,
`connection_queue_test.go`, and `errors_test.go`.

### 10. ACP v2 Preview client

The `github.com/coder/acp-go-sdk/experimental/v2` package implements the
Preview client over the shared stdio transport. It uses handwritten types
for the [pinned v2 schema](schema/v2/README.md). The application owns the
agent process and its streams.

The Preview client enables `acp.WithStrictResponses()`. This option validates
the JSON-RPC reply envelope and uses `json.Number` for numbers in peer error data.
Its inbound error diagnostics omit peer data.
`v2.LegacyPeerError` identifies a recognized v1 peer. When `errors.As` finds
that error, the application can start a fresh process and connect its v1 client.

The paired-pipe tests cover both prompt acknowledgement orders, replay,
negotiation, callback cancellation, and notification drain after EOF.

### 11. Bounded outbound extension requests

`ClientSideConnection.BeginBoundedExtension` requires a context with a
deadline and opt-in through `WithBoundedExtensionWrites(baseline)`. Pass the
writer's existing write deadline, or `time.Time{}` for a writer with none.
After opting in, only the connection may set that deadline. It uses the
earlier of the baseline and request deadlines and restores the baseline
before other writes can proceed, even if setting the request deadline failed.
Without opt-in, the SDK leaves the writer's deadline untouched. Probe with
`SupportsBoundedExtensionRequests` before advertising the capability.
The probe tries a finite deadline and restores the baseline before other
writes can proceed. It checks the setter; the writer and any wrappers must
honor the deadline for the entire synchronous `Write` without affecting
read-side protocol work. Direct `*tls.Conn` writers support ordinary calls
but not bounded writes, even after handshake.
`ErrBoundedWriteUnsupported` indicates missing opt-in or unavailable deadline
support, not other failures to set a deadline.

The request uses a context-aware writer gate and an optional final owner
check before the synchronous write.

A nil handle together with `errors.As(err, &notSent)` (where `notSent` is a
`*RequestNotSentError`) proves the request never reached `Write`. A non-nil
handle means `Write` was attempted. Do not replay based on its error, even
if the writer itself wraps `RequestNotSentError` from another operation.
On opted-in connections, a partial frame from either an ordinary or a bounded
write closes the connection's `Done` channel, as does an unrecoverable deadline
state. Writer invalidation is visible before `Done` closes, so subsequent
ordinary requests and notifications report `ErrPeerDisconnected`. The
caller still owns and must close the streams.
After writer invalidation, the v1 client caller must close or unblock the
borrowed reader. `Done` does not mean that reads have stopped. If using the
underlying `Connection` or the v2 client, unblock the reader before waiting
on its `NotificationsDone` channel.

The handle validates responses for this request only, rejecting case aliases
and duplicate fields and allowing only JSON whitespace after the closing brace.
A malformed response with a pending bounded ID cannot complete an ordinary
call through a conflicting ID. Only frames with a pending bounded ID undergo
the extra envelope decode. Only the first malformed reply that the receiver
can correlate reports a local error. Syntax errors can prevent that lookup.
Neither malformed replies nor wait timeouts discard correlation or cancel
the peer, so callers can observe a late response.
Bounded waits do not wait for preceding notifications to finish once the
reply is read. Inbound byte-budget backpressure can still pause the shared
receiver before it reads the reply; do not rely on independent reply progress
from a notification handler that can hold up byte admission.
Always close a non-nil handle when it is no longer needed, even if it came with
a write error. Ordinary extension calls retain their API and response parsing.
No schema or generated bindings changed.

## Code generation is self-contained

`cmd/generate` emits every fork-specific addition, so `make version` (or
`cd cmd/generate && go run .`) reproduces the generated files:

- `ClientSideConnection.isKnownMethod` in `client_gen.go`
  (`cmd/generate/internal/emit/dispatch.go`).
- The four `LegacyModels *LegacyModels` fields on `NewSessionResponse`,
  `LoadSessionResponse`, `ResumeSessionResponse`, and `UnstableForkSessionResponse`
  (`needsLegacyModelsField` in `cmd/generate/internal/emit/types.go`).

`TestGenerator_ForkCompatibility` checks these generated fields and the known-method
guard against the current schema. Runtime tests verify legacy model decoding,
model-selection requests, vendor requests, and extension notification dispatch.

Do not hand-edit generated `_gen.go` files. If you need a new fork field or
helper in a generated file, add it to the generator so it survives the next
regenerate.

## Upgrading from upstream

1. Rebase the fork branch onto the new upstream tag.
1. Run `make version` to regenerate bindings, then `make fmt`.
1. Confirm `git status` is clean after regenerate (no drift). If a fork field or
   helper disappeared, port it into `cmd/generate` rather than re-adding it by
   hand.
1. Re-run `go test ./...` and confirm the `TestExtensionMethods_*`,
   `TestLegacy*`, and `TestConnectionFailsFastOnNotificationQueueOverflow*`
   tests still pass.
1. Re-point Kandev's `apps/backend/go.mod` `replace` at the new commit.
