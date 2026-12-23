# Changelog

## 2.1.2

- Documentation rewrite: installation, acknowledgement modes, manual/deferred
  ack for batch consumers, constructor/server options, life signs, reconnect
  and shutdown, tests.
- Expanded unit test suite: ack modes, STOMP 1.1/1.2 ack signatures, prefetch,
  connection/subscription options, callback errors, heartbeat/disconnect
  reconnect hooks, non-fatal broker errors, send/life sign failures and
  `connect_with_retry`.
- Legacy integration tests now require `AMQ_INTEGRATION_TESTS=1` and broker
  environment variables; they are skipped by default.

## 2.1.1

- STOMP 1.1 and 1.2 compatible acknowledgement: `Connection11` requires the
  subscription id as second argument while `Connection12` takes only the
  ack/message id.

## 2.1.0

- Added `prefetch_size` (constructor or `server`) instead of hardcoded `1`.
- Added `ack_mode`: `auto`, `early` and `manual` (deferred ack).
- Added `connection_class`, `connection_kwargs`, `client_id`, `auto_connect`.
- Added `stop_event`, `connect_with_retry()`, configurable reconnect delay and
  attempts, `exit_on_error=False`, reconnect hooks.
- `send_message()` now returns `True`/`False`, supports `content_type` and
  reconnects on failure.
- Added life sign `variables` and accurate `ERRORS` status.
- Added unit tests with fake STOMP connections.

## 2.0.3

- Previous release (stomp.py 8, heartbeat-triggered reconnection).
