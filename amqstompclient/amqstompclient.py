"""ActiveMQ STOMP client with optional manual/deferred acknowledgements.

The historical ``earlyack`` option is still supported.  Version 2.1 adds
``prefetch_size``, ``ack_mode`` (``auto`` / ``early`` / ``manual``),
configurable connection classes/kwargs, non-exiting error handling and
optional reconnect hooks so batch consumers (database/Elasticsearch feeders)
can acknowledge a message only after their batch has been committed.
"""

from collections import defaultdict
import datetime
import inspect
import json
import logging
import os
import sys
import threading
import time

import stomp
import stomp.utils

logger = logging.getLogger(__name__)
amqclientversion = "2.1.2"
_ACK_MODES = ("auto", "early", "manual")


##################################################################################
# AMQ Listener
##################################################################################

class AMQListener(stomp.ConnectionListener):
    """STOMP listener used by :class:`AMQClient`.

    ``callback`` is called as ``callback(destination, body, headers)``.
    The acknowledgement strategy depends on ``client.ack_mode``:

    * ``auto`` (default): ack after the callback returns;
    * ``early``: ack before calling the callback (old ``earlyack=True``);
    * ``manual``: never ack automatically; the caller must call
      ``client.ack(headers)`` once the message has actually been processed.
    """

    def __init__(self, amqconn, callback):
        self.internal_conn = amqconn
        self.callback = callback
        self.globalerrors = 0
        self.errors = 0
        self.globalmessages = 0
        self.received = defaultdict(int)

    def on_connected(self, frame) -> None:
        session = getattr(frame, "headers", {}).get("session")
        if session:
            logger.info("#=- Connected to ActiveMQ broker (session %s)", session)

    def on_disconnected(self) -> None:
        logger.warning("#=- Disconnected from ActiveMQ broker")
        self.internal_conn.handle_disconnect()

    def on_error(self, frame) -> None:
        logger.error('#=- Received an error "%s"' % frame)
        self.errors += 1
        self.internal_conn.general_error()

    def on_heartbeat_timeout(self) -> None:
        logger.warning("#=- HEART BEAT TIMEOUT ERROR")
        self.internal_conn.heartbeat_timeout()

    def on_message(self, frame: stomp.utils.Frame) -> None:
        headers = frame.headers
        message = frame.body
        conn = self.internal_conn

        if conn.ack_mode == "early":
            logger.debug("Early ack")
            conn.ack(headers)

        destination = headers.get("destination", "NA")
        logger.debug("#=->>>> Message received (%s) PAYLOAD=%d", destination, len(message))

        self.received[destination] += 1
        self.globalmessages += 1

        try:
            if self.callback is not None:
                self.callback(destination, message, headers)
            else:
                logger.warning("#=- No call back defined")
        except Exception as exc:
            self.globalerrors += 1
            logger.error("ERROR:%s", exc, exc_info=True)

        if conn.ack_mode == "auto":
            conn.ack(headers)
        logger.debug("#=-<<<< Message handled")


class AMQClient:
    """ActiveMQ STOMP client with reconnection, prefetch and ack strategies.

    Args:
        server: connection dictionary with ``ip``, ``port``, ``login`` and
            ``password``.  Optional keys: ``heartbeats``, ``prefetch_size``,
            ``ack_mode``, ``earlyack``, ``connection_class``,
            ``connection_kwargs``, ``client_id``, ``reconnect_delay``,
            ``reconnect_attempts``, ``exit_on_error`` and
            ``reconnect_on_disconnect``.
        module: dictionary with at least ``name`` and ``version``; optional
            ``lifesign`` destination.
        subscription: iterable of STOMP destinations to subscribe to.
        callback: ``callback(destination, message, headers)`` callable.
        heart_beat_receive_scale: stomp.py heartbeat receive grace factor.
        listener_class: listener class, default :class:`AMQListener`.
        prefetch_size: ActiveMQ ``activemq.prefetchSize`` value (default 1).
        ack_mode: ``auto``, ``early`` or ``manual`` (default ``auto``, or
            ``early`` when legacy ``server["earlyack"]`` is true).
        connection_class: stomp.py connection class (default
            ``stomp.Connection``; use ``stomp.Connection12`` for STOMP 1.2).
        connection_kwargs: extra keyword arguments passed to the connection.
        auto_connect: connect immediately in the constructor (default true).
        stop_event: optional ``threading.Event`` used by reconnect/shutdown.
        reconnect_delay: seconds between reconnect attempts (default 5).
        reconnect_attempts: maximum reconnect attempts (default 30).
        exit_on_error: preserve the historical ``os._exit(1)`` on broker
            error; set false for managed services that count errors instead.
        client_id: client-id header (defaults to ``module["name"]``).
        reconnect_on_disconnect: trigger reconnection from ``on_disconnected``.
    """

    def __init__(
        self,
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
    ):
        logger.debug("#=-" * 20)
        logger.debug("#=- Starting AMQ Connection%s", amqclientversion)
        logger.debug("#=-" * 20)
        logger.debug("#=- Module       :%s", module.get("name", "NA"))
        logger.debug("#=- IP           :%s", server.get("ip"))
        logger.debug("#=- Port         :%s", server.get("port"))
        logger.debug("#=- Login        :%s", server.get("login"))
        password = server.get("password") or ""
        logger.debug("#=- Password     :%s", "*" * len(password))
        logger.debug("#=- Subscription :%s", subscription)
        logger.debug("#=- Beat         :%s", heart_beat_receive_scale)

        self.starttime = datetime.datetime.now()
        self.heart_beat_receive_scale = heart_beat_receive_scale
        self.listener_class = listener_class

        self.conn = None
        self.listener = None
        self.sent = defaultdict(int)
        self.subscription = list(subscription or [])
        self.callback = callback
        self.server = server
        self.module = module
        self.heartbeaterrors = 0
        self.connections = 0
        self.stop_event = stop_event

        if ack_mode is None:
            ack_mode = server.get("ack_mode")
        if ack_mode is None:
            ack_mode = "early" if server.get("earlyack") else "auto"
        if ack_mode not in _ACK_MODES:
            raise ValueError(
                "ack_mode must be one of %s, got %r" % (_ACK_MODES, ack_mode)
            )
        self.ack_mode = ack_mode
        self.earlyack = ack_mode == "early"

        if prefetch_size is None:
            prefetch_size = server.get("prefetch_size", server.get("prefetchSize", 1))
        self.prefetch_size = max(1, int(prefetch_size))

        self.connection_class = (
            connection_class
            or server.get("connection_class")
            or stomp.Connection
        )
        self.connection_kwargs = dict(server.get("connection_kwargs") or {})
        if connection_kwargs:
            self.connection_kwargs.update(connection_kwargs)

        self.reconnect_delay = max(
            0.0, float(server.get("reconnect_delay", reconnect_delay))
        )
        self.reconnect_attempts = max(
            1, int(server.get("reconnect_attempts", reconnect_attempts))
        )
        self.exit_on_error = bool(server.get("exit_on_error", exit_on_error))
        self.reconnect_on_disconnect = bool(
            server.get("reconnect_on_disconnect", reconnect_on_disconnect)
        )
        self.reconnect_on_heartbeat = bool(
            server.get("reconnect_on_heartbeat", reconnect_on_heartbeat)
        )
        self.client_id = client_id or server.get("client_id") or module.get("name")
        self._conn_lock = threading.RLock()
        self._reconnect_lock = threading.RLock()
        self._ack_requires_subscription = False

        logger.debug("#=- Subscription :%s", self.subscription)
        logger.debug("#=- Early Ack    :%s", self.earlyack)
        logger.debug("#=- Ack mode     :%s", self.ack_mode)
        logger.debug("#=- Prefetch     :%s", self.prefetch_size)
        logger.debug("#=-" * 20)

        if auto_connect:
            self.create_connection()

    def _is_stopped(self) -> bool:
        return self.stop_event is not None and self.stop_event.is_set()

    def is_connected(self) -> bool:
        conn = self.conn
        if conn is None:
            return False
        is_connected = getattr(conn, "is_connected", None)
        if callable(is_connected):
            try:
                return bool(is_connected())
            except Exception:
                return False
        return True

    def disconnect(self) -> None:
        logger.info("#=- Disconnecting...")
        with self._conn_lock:
            conn, self.conn = self.conn, None
        if conn is None:
            return
        try:
            conn.disconnect()
        except Exception:
            logger.debug("#=- Unable to disconnect cleanly", exc_info=True)
        try:
            transport = getattr(conn, "transport", None)
            if transport is not None:
                transport.stop()
        except Exception:
            logger.debug("#=- Unable to stop transport", exc_info=True)

    def create_connection(self):
        logger.info("#=- Creating connection.")
        heartbeats = self.server.get("heartbeats", (10000, 20000))
        kwargs = {
            "heartbeats": heartbeats,
            "heart_beat_receive_scale": self.heart_beat_receive_scale,
        }
        kwargs.update(self.connection_kwargs)

        with self._conn_lock:
            if self.conn is not None:
                try:
                    self.conn.disconnect()
                except Exception:
                    pass
            conn = self.connection_class(
                [(self.server["ip"], self.server["port"])], **kwargs
            )
            self.conn = conn
            self.listener = self.listener_class(self, self.callback)
            conn.set_listener("simplelistener", self.listener)
            conn.connect(
                self.server["login"],
                self.server["password"],
                wait=True,
                headers={"client-id": self.client_id},
            )
            if not self.is_connected():
                raise ConnectionError("STOMP connection not established")
            try:
                self._ack_requires_subscription = (
                    "subscription" in inspect.signature(conn.ack).parameters
                )
            except (TypeError, ValueError):
                self._ack_requires_subscription = False
            logger.debug("#=- Login passed.")
            self.connections += 1

            subscribed = set()
            curid = 1
            for sub in self.subscription:
                if not sub or sub in subscribed:
                    continue
                logger.debug("#=- Subscribing to:" + sub)
                conn.subscribe(
                    destination=sub,
                    id=curid,
                    ack="client",
                    headers={"activemq.prefetchSize": self.prefetch_size},
                )
                subscribed.add(sub)
                curid += 1
        return conn

    def connect_with_retry(self, stop_event=None, initial_delay=1.0, max_delay=30.0):
        """Connect, retrying with exponential backoff until success/stop."""
        stop = stop_event if stop_event is not None else self.stop_event
        delay = max(0.0, float(initial_delay))
        while stop is None or not stop.is_set():
            try:
                return self.create_connection()
            except Exception as exc:
                logger.warning(
                    "#=- Unable to connect to ActiveMQ at %s:%s: %s (retrying in %.0fs)",
                    self.server.get("ip"),
                    self.server.get("port"),
                    exc,
                    delay,
                )
                if stop is not None:
                    if stop.wait(delay):
                        return None
                else:
                    time.sleep(delay)
                delay = min(max(delay * 2, 1.0), max_delay)
        return None

    def ack(self, headers_or_id, subscription=None) -> bool:
        """Acknowledge a message by headers or ack/message-id.

        For ``ack_mode="manual"`` the consumer callback stores the headers and
        calls this method after its database/Elasticsearch commit succeeded.
        STOMP 1.1 requires the subscription id as second argument while STOMP
        1.2 only takes the ack/message id, so the client adapts to its
        connection class automatically.
        """
        conn = self.conn
        if conn is None:
            return False
        if isinstance(headers_or_id, dict):
            headers = headers_or_id
            ack_id = headers.get("ack") or headers.get("message-id")
            if subscription is None:
                subscription = headers.get("subscription")
        else:
            ack_id = headers_or_id
        if not ack_id:
            return False
        try:
            if self._ack_requires_subscription:
                conn.ack(ack_id, subscription)
            else:
                conn.ack(ack_id)
            return True
        except Exception as exc:
            logger.warning("#=- Unable to acknowledge message %s: %s", ack_id, exc)
            return False

    def send_message(self, destination, message, headers=None, content_type=None) -> bool:
        if self._is_stopped():
            return False
        logger.debug(
            "#=- Send Message to %s. LEN=%s",
            destination,
            len(message) if message is not None else 0,
        )
        send_headers = dict(headers or {})
        if content_type:
            send_headers.setdefault("content-type", content_type)

        if not self.is_connected():
            try:
                self.create_connection()
            except Exception as exc:
                logger.error("#=- Unable to reconnect before sending: %s", exc)
                return False

        try:
            self.conn.send(
                body=message,
                destination=destination,
                headers=send_headers or None,
            )
            self.sent[destination] += 1
            return True
        except Exception as exc:
            logger.error("#=- Error raised while sending: %s", exc, exc_info=True)
            self.disconnect()
            if not self._is_stopped():
                if self.stop_event is not None:
                    self.stop_event.wait(self.reconnect_delay)
                else:
                    time.sleep(self.reconnect_delay)
                if not self._is_stopped():
                    try:
                        self.create_connection()
                    except Exception as reconnect_exc:
                        logger.error(
                            "#=- Unable to reconnect after send error: %s",
                            reconnect_exc,
                        )
            return False

    def send_life_sign(self, variables=None, destination=None) -> bool:
        if self.listener is None and self.callback is None:
            # A publisher-only client still has a listener after create_connection.
            pass
        target = destination or self.module.get("lifesign")
        if not target:
            logger.error(
                "Unable to send life sign. Target queue not defined in module parameters."
            )
            return False
        payload = self.generate_life_sign(variables=variables)
        return self.send_message(
            target,
            json.dumps(payload),
            content_type="application/json",
        )

    def generate_life_sign(self, variables=None):
        listener = self.listener
        errors = listener.globalerrors if listener is not None else 0
        internalerrors = listener.errors if listener is not None else 0
        failed = errors or internalerrors or self.heartbeaterrors
        payload = {
            "error": "ERRORS" if failed else "OK",
            "type": "lifesign",
            "eventtype": "lifesign",
            "module": self.module.get("name"),
            "version": self.module.get("version"),
            "alive": 1,
            "errors": errors,
            "internalerrors": internalerrors,
            "heartbeaterrors": self.heartbeaterrors,
            "messages": listener.globalmessages if listener is not None else 0,
            "received": dict(listener.received) if listener is not None else {},
            "sent": dict(self.sent),
            "amqclientversion": amqclientversion,
            "starttimets": self.starttime.timestamp(),
            "starttime": str(self.starttime),
            "connections": self.connections,
        }
        if variables:
            payload.update(variables)
        return payload

    def handle_disconnect(self) -> None:
        if self.reconnect_on_disconnect and not self._is_stopped():
            self.reconnect_and_listen()

    def heartbeat_timeout(self) -> None:
        self.heartbeaterrors += 1
        if self.reconnect_on_heartbeat and not self._is_stopped():
            self.reconnect_and_listen()

    def general_error(self) -> None:
        logger.error("#=- General Error.")
        if self.exit_on_error:
            logger.error("#=- Exiting process.")
            time.sleep(5)
            os._exit(1)

    def listener_disconnect(self) -> None:
        if not self._is_stopped():
            self.reconnect_and_listen()

    def reconnect_and_listen(self) -> bool:
        with self._reconnect_lock:
            for n in range(1, self.reconnect_attempts + 1):
                if self._is_stopped():
                    return False
                try:
                    logger.debug("#=- Reconnecting: Attempt %d" % n)
                    if self.stop_event is not None:
                        if self.stop_event.wait(self.reconnect_delay):
                            return False
                    else:
                        time.sleep(self.reconnect_delay)
                    self.create_connection()
                    return True
                except Exception as exc:
                    logger.error("#=- Reconnect attempt failed: %s", exc)
            return False
