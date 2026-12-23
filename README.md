# amqstompclient

A Python 3 STOMP client for ActiveMQ built on top of
[`stomp.py`](https://github.com/jasonrbriggs/stomp.py). It provides automatic
reconnection on heartbeat loss, subscription management, life signs for the Nyx
console and configurable acknowledgement modes for both simple consumers and
batch consumers (database / Elasticsearch feeders).

As of version 2.1, `amqstompclient` targets `stomp.py >= 8.2` and is tested
with `stomp.py` 9.0.0.

## Installation

```shell
pip install amqstompclient
```

For a specific release from GitHub:

```shell
pip install "amqstompclient @ https://github.com/snuids/amqstompclient/archive/refs/tags/2.2.0.tar.gz"
```

## Quick start — publisher and life sign

```python
from amqstompclient import amqstompclient
import logging
import time

logging.basicConfig(level=logging.INFO)

server = {
    "ip": "127.0.0.1",
    "port": 61613,
    "login": "admin",
    "password": "*****",
    "heartbeats": (2000, 3000),
}

conn = amqstompclient.AMQClient(
    server,
    {"name": "TEST", "version": "1.0.0", "lifesign": "/topic/NYX_MODULE_INFO"},
    [],  # no subscriptions
)

while True:
    time.sleep(5)
    conn.send_life_sign()
```

## Quick start — consumer callback

```python
from amqstompclient import amqstompclient


def on_message(destination, body, headers):
    print(destination, body)


conn = amqstompclient.AMQClient(
    {
        "ip": "127.0.0.1",
        "port": 61613,
        "login": "admin",
        "password": "*****",
        "heartbeats": (2000, 3000),
    },
    {"name": "TEST", "version": "1.0.0", "lifesign": "/topic/HELLO"},
    ["/topic/TEST"],
    callback=on_message,
)
```

The callback signature is always:

```python
callback(destination: str, body: bytes | str, headers: dict)
```

## Acknowledgement modes

The acknowledgement strategy is selected with `ack_mode` (constructor keyword
or `server["ack_mode"]`):

| Mode | Behaviour | Typical use |
| --- | --- | --- |
| `auto` | Acknowledges after a successful callback (default); a callback exception leaves the message unacknowledged for redelivery | simple consumers |
| `early` | Acknowledges before calling the callback | at-most-once consumers; also enabled by legacy `server["earlyack"] = True` |
| `manual` | Never acknowledges automatically; the caller calls `client.ack(headers)` | batch consumers that flush to a database/Elasticsearch before acking |

### Manual / deferred ack for batch consumers

Manual ack ensures a message is acknowledged only after the batch has been
committed. If the database or Elasticsearch flush fails, the message is
redelivered by ActiveMQ instead of being lost.

```python
from collections import deque
from amqstompclient import amqstompclient

queue = deque()


def on_message(destination, body, headers):
    # Only enqueue; do not acknowledge yet.
    queue.append((body, headers))


client = amqstompclient.AMQClient(
    {
        "ip": "amqc",
        "port": 61613,
        "login": "admin",
        "password": "*****",
        "heartbeats": (2000, 3000),
        "prefetch_size": 200,
        "ack_mode": "manual",
        "connection_class": stomp.Connection12,
        "connection_kwargs": {"timeout": 10, "reconnect_attempts_max": 1},
        "reconnect_on_disconnect": False,
        "reconnect_on_heartbeat": False,
        "exit_on_error": False,
    },
    {"name": "MY_FEEDER", "version": "1.0.0", "lifesign": "/topic/NYX_MODULE_INFO"},
    ["/topic/NYX_AIRPORT_FLI_JSON"],
    callback=on_message,
    heart_beat_receive_scale=10,
    auto_connect=False,
    stop_event=stop_event,
)
client.connect_with_retry(stop_event)

# ... receive messages, commit the batch, then:
for body, headers in committed_headers:
    client.ack(headers)
```

## Life signs

`send_life_sign()` publishes a JSON lifesign to `module["lifesign"]` with the
fields expected by the Nyx console:

- `error` (`OK` / `ERRORS`), `type`, `eventtype`, `module`, `version`, `alive` ;
- `errors` (callback errors), `internalerrors` (broker errors),
  `heartbeaterrors`, `ackerrors` (failed acknowledgements) ;
- `messages`, `received`, `sent`, `connections` ;
- `amqclientversion`, `starttimets`, `starttime`.

Extra fields can be added with `variables`:

```python
conn.send_life_sign(variables={"platform": "linux", "icon": "database"})
```

## Constructor

```python
AMQClient(
    server,
    module,
    subscription,
    callback=None,
    heart_beat_receive_scale=2.0,
    listener_class=AMQListener,
    *,
    prefetch_size=None,
    ack_mode=None,
    connection_class=None,
    connection_kwargs=None,
    auto_connect=True,
    stop_event=None,
    reconnect_delay=5.0,
    reconnect_attempts=30,
    exit_on_error=True,
    client_id=None,
    reconnect_on_disconnect=False,
    reconnect_on_heartbeat=True,
    ack_on_callback_error=False,
)
```

### `server` dictionary

| Key | Default | Description |
| --- | --- | --- |
| `ip`, `port` | required | ActiveMQ STOMP endpoint |
| `login`, `password` | required | broker credentials |
| `heartbeats` | `(10000, 20000)` | `stomp.py` heartbeat values |
| `prefetch_size` / `prefetchSize` | `1` | ActiveMQ `activemq.prefetchSize` |
| `ack_mode` | `auto` | `auto`, `early` or `manual` |
| `earlyack` | `False` | legacy alias for `ack_mode="early"` |
| `connection_class` | `stomp.Connection` | use `stomp.Connection12` for STOMP 1.2 |
| `connection_kwargs` | `{}` | extra keyword arguments passed to the connection class |
| `client_id` | `module["name"]` | `client-id` STOMP header |
| `reconnect_delay` | `5.0` | delay between reconnect attempts (seconds) |
| `reconnect_attempts` | `30` | maximum reconnect attempts |
| `exit_on_error` | `True` | keep legacy `os._exit(1)` on broker error; set `False` for managed services |
| `reconnect_on_disconnect` | `False` | trigger reconnect from `on_disconnected` |
| `reconnect_on_heartbeat` | `True` | trigger reconnect from `on_heartbeat_timeout` |
| `ack_on_callback_error` | `False` | legacy auto-ack even when the callback raises; keep `False` to allow broker redelivery |

### Methods

| Method | Description |
| --- | --- |
| `create_connection()` | create the STOMP connection and subscribe to `subscription`; raises on failure |
| `connect_with_retry(stop_event=None, initial_delay=1.0, max_delay=30.0)` | exponential-backoff connection loop; stops when `stop_event` is set |
| `is_connected()` | returns the connection state |
| `disconnect()` | disconnects and stops the transport |
| `ack(headers_or_id, subscription=None)` | acknowledges a message; supports STOMP 1.1 (needs subscription) and STOMP 1.2 (ack id) |
| `send_message(destination, message, headers=None, content_type=None)` | sends a message and reconnects on send failure; returns `True`/`False` |
| `send_life_sign(variables=None, destination=None)` | publishes a Nyx life sign |
| `generate_life_sign(variables=None)` | builds the life sign dictionary without sending it |

## Reconnection and shutdown

- `connect_with_retry()` retries connection failures with exponential backoff
  until success or until `stop_event` / `disconnect()` cancels it.
- `heartbeat_timeout` increments `heartbeaterrors` and, when
  `reconnect_on_heartbeat` is enabled, schedules a single reconnect worker.
- `on_disconnected` can optionally reconnect when `reconnect_on_disconnect=True`;
  listener-triggered reconnects run in a daemon thread, never in the
  `stomp.py` receiver thread.
- Replacing a connection closes the previous connection and stops its
  transport; a failed `connect()` cleans up the half-open connection.
- `client.disconnect()` cancels any pending reconnect and suppresses
  `reconnect_on_disconnect` during the intentional shutdown.
- `exit_on_error=False` keeps broker errors non-fatal; inspect
  `client.listener.errors` and `client.heartbeaterrors` to report them in life
  signs.
- Always call `client.disconnect()` during graceful shutdown.

## Legacy `earlyack`

The historical option is still supported:

```python
server = {
    "ip": "activemq.example",
    "port": 61613,
    "login": "admin",
    "password": "*****",
    "heartbeats": (30000, 30000),
    "earlyack": True,
}
```

## Tests

Unit tests do not need an ActiveMQ broker:

```shell
python -m unittest discover -s tests -v
```

The legacy integration tests in `amqstompclient/test_amqstompclient.py` are
skipped unless `AMQ_INTEGRATION_TESTS=1` and the broker connection variables
(`AMQ_HOST`, `AMQ_PORT`, `AMQ_LOGIN`, `AMQ_PASSWORD`) are set.

## Version history

See [CHANGELOG.md](CHANGELOG.md).
