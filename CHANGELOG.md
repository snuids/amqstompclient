# Changelog

## Unreleased

- Mask the broker password in debug logs with a fixed `*****` value (no
  password-length leak).
- Moved `simpletest.py` from the installed `amqstompclient` package to
  `examples/simpletest.py` and read broker credentials from environment
  variables.
- Removed the tracked `.DS_Store` file and ignored it in Git.

## 2.2.0

- `ack_mode="auto"` no longer acknowledges a message when its callback raised;
  the message stays unacknowledged for ActiveMQ redelivery. Set
  `ack_on_callback_error=True` (constructor or `server`) to restore the legacy
  always-ack behaviour.
- `send_message()` now captures the connection it uses and only drops that
  connection on failure; a concurrent reconnect that already installed a new
  healthy connection is no longer torn down.
- Added a concurrency/race test for send vs reconnect and tests for the new
  callback-error acknowledgement policy.

## 2.1.3

- Connection lifecycle hardening: closing/replacing a connection now stops the
  old transport and removes its listener; a failed `connect()` no longer leaves
  `self.conn`/listener pointing to a half-open connection.
- `disconnect()` cancels any pending reconnect and never triggers
  `reconnect_on_disconnect` during an intentional shutdown.
- Listener-triggered reconnects (`on_disconnected`, `on_heartbeat_timeout`) run
  in a single background daemon thread instead of blocking the `stomp.py`
  receiver thread; cancellation wakes pending reconnect delays immediately.
- Thread-safe statistics: listener counters and life sign snapshots are
  protected by locks; `ack` failures are counted in `ackerrors` and reported
  in life signs.
- `send_life_sign()` connects before building the first life sign when
  `auto_connect=False`, and the dead no-op check was removed.
- `connect_with_retry()` now honors cancellation via `disconnect()` and keeps
  true exponential backoff (with a 1 s minimum after an initial 0 delay).
- Added tests for disconnect/reconnect races, connection replacement cleanup,
  failed connection cleanup, ack errors, life sign auto-connect and listener
  snapshots.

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
