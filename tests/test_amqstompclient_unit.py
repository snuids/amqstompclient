import json
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

from amqstompclient import amqstompclient as amq


class FakeConnection:
    instances = []

    def __init__(self, hosts, **kwargs):
        self.hosts = hosts
        self.kwargs = kwargs
        self.connected = False
        self.subscriptions = []
        self.acked = []
        self.sent = []
        self.disconnected = False
        self.transport_stopped = False
        self.listener = None
        self.fail_send = False
        self.transport = SimpleNamespace(stop=self._stop_transport)
        FakeConnection.instances.append(self)

    def _stop_transport(self):
        self.transport_stopped = True
        self.connected = False

    def set_listener(self, name, listener):
        self.listener = listener
        self.listener_name = name

    def remove_listener(self, name):
        self.listener_removed = name
        self.listener = None

    def connect(self, login, password, wait=True, headers=None):
        self.login = login
        self.password = password
        self.wait = wait
        self.connect_headers = headers
        self.connected = True

    def is_connected(self):
        return self.connected

    def subscribe(self, destination=None, id=None, ack=None, headers=None):
        self.subscriptions.append({
            "destination": destination,
            "id": id,
            "ack": ack,
            "headers": headers,
        })

    def ack(self, ack_id):
        self.acked.append(ack_id)

    def send(self, body=None, destination=None, headers=None, **kwargs):
        if self.fail_send:
            raise ConnectionError("send failed")
        self.sent.append({
            "body": body,
            "destination": destination,
            "headers": headers,
            **kwargs,
        })

    def disconnect(self):
        self.disconnected = True
        self.connected = False


class FakeConnection11(FakeConnection):
    def ack(self, ack_id, subscription):
        self.acked.append((ack_id, subscription))


def wait_until(predicate, timeout=2.0, interval=0.01):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def frame(message_id="msg-1", destination="/topic/TEST", body=b"{}"):
    return SimpleNamespace(
        headers={
            "destination": destination,
            "message-id": message_id,
            "ack": "ack-" + message_id,
            "subscription": "1",
        },
        body=body,
    )


class AMQClientTests(unittest.TestCase):
    def setUp(self):
        FakeConnection.instances.clear()

    def make_client(self, **kwargs):
        server = {
            "ip": "amqc",
            "port": 61613,
            "login": "admin",
            "password": "secret",
            "heartbeats": (2000, 3000),
            "connection_class": FakeConnection,
            "connection_kwargs": {"timeout": 10, "auto_decode": False},
        }
        server.update(kwargs.pop("server", {}))
        module = {
            "name": "TEST",
            "version": "1.0.0",
            "lifesign": "/topic/NYX_MODULE_INFO",
        }
        return amq.AMQClient(
            server,
            module,
            kwargs.pop("subscription", ["/topic/A", "/topic/B"]),
            **kwargs,
        )

    # -- connection / subscription options --------------------------------
    def test_connection_options_prefetch_and_subscriptions(self):
        client = self.make_client(
            heart_beat_receive_scale=10,
            prefetch_size=200,
            ack_mode="manual",
            connection_class=FakeConnection,
            subscription=["/topic/A", "", "/topic/A", "/topic/B", None],
        )
        conn = FakeConnection.instances[-1]
        self.assertEqual(conn.hosts, [("amqc", 61613)])
        self.assertEqual(conn.kwargs["heartbeats"], (2000, 3000))
        self.assertEqual(conn.kwargs["heart_beat_receive_scale"], 10)
        self.assertEqual(conn.kwargs["timeout"], 10)
        self.assertFalse(conn.kwargs["auto_decode"])
        self.assertEqual(conn.connect_headers, {"client-id": "TEST"})
        self.assertEqual(
            [s["destination"] for s in conn.subscriptions],
            ["/topic/A", "/topic/B"],
        )
        self.assertEqual([s["id"] for s in conn.subscriptions], [1, 2])
        self.assertTrue(all(s["ack"] == "client" for s in conn.subscriptions))
        self.assertTrue(
            all(s["headers"]["activemq.prefetchSize"] == 200 for s in conn.subscriptions)
        )
        self.assertEqual(client.connections, 1)
        self.assertTrue(client.is_connected())

    def test_prefetch_size_from_server_and_defaults(self):
        client = self.make_client(server={"prefetch_size": 42}, subscription=[])
        self.assertEqual(client.prefetch_size, 42)
        client_default = self.make_client(subscription=[])
        self.assertEqual(client_default.prefetch_size, 1)
        client_camel = self.make_client(server={"prefetchSize": 7}, subscription=[])
        self.assertEqual(client_camel.prefetch_size, 7)

    def test_custom_client_id_and_connection_kwargs_merge(self):
        client = self.make_client(
            server={"client_id": "custom-client", "connection_kwargs": {"timeout": 3}},
            connection_kwargs={"reconnect_attempts_max": 1},
            subscription=[],
        )
        conn = FakeConnection.instances[-1]
        self.assertEqual(conn.connect_headers, {"client-id": "custom-client"})
        self.assertEqual(conn.kwargs["timeout"], 3)
        self.assertEqual(conn.kwargs["reconnect_attempts_max"], 1)
        self.assertEqual(client.client_id, "custom-client")

    def test_auto_connect_false_skips_connection(self):
        client = self.make_client(auto_connect=False)
        self.assertIsNone(client.conn)
        self.assertFalse(client.is_connected())
        self.assertEqual(client.connections, 0)

    def test_invalid_ack_mode_rejected(self):
        with self.assertRaises(ValueError):
            self.make_client(ack_mode="bogus", subscription=[])

    # -- acknowledgement modes --------------------------------------------
    def test_auto_ack_after_callback(self):
        events = []
        client = self.make_client(
            callback=lambda destination, body, headers: events.append(
                ("callback", len(FakeConnection.instances[-1].acked))
            ),
        )
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(events, [("callback", 0)])
        self.assertEqual(conn.acked, ["ack-msg-1"])
        self.assertEqual(client.listener.received["/topic/TEST"], 1)
        self.assertEqual(client.listener.globalmessages, 1)

    def test_early_ack_before_callback(self):
        events = []
        client = self.make_client(
            server={"earlyack": True},
            callback=lambda destination, body, headers: events.append(
                ("callback", len(FakeConnection.instances[-1].acked))
            ),
        )
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(client.ack_mode, "early")
        self.assertTrue(client.earlyack)
        self.assertEqual(events, [("callback", 1)])
        self.assertEqual(conn.acked, ["ack-msg-1"])

    def test_manual_ack_is_deferred_until_ack_call(self):
        seen = []
        client = self.make_client(
            ack_mode="manual",
            callback=lambda destination, body, headers: seen.append(headers),
        )
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame(message_id="manual-1"))
        self.assertEqual(conn.acked, [])
        self.assertEqual(len(seen), 1)
        self.assertTrue(client.ack(seen[0]))
        self.assertEqual(conn.acked, ["ack-manual-1"])
        # Explicit ack id with no headers still works on STOMP 1.2.
        self.assertTrue(client.ack("direct-id"))
        self.assertEqual(conn.acked, ["ack-manual-1", "direct-id"])

    def test_manual_ack_failures_return_false(self):
        client = self.make_client(ack_mode="manual", subscription=[])
        conn = FakeConnection.instances[-1]
        self.assertFalse(client.ack({}))
        self.assertFalse(client.ack(None))
        with mock.patch.object(conn, "ack", side_effect=RuntimeError("ack failed")):
            self.assertFalse(client.ack("ack-1"))
        client.conn = None
        self.assertFalse(client.ack("ack-1"))

    def test_ack_supports_stomp11_subscription_signature(self):
        client = self.make_client(
            server={"connection_class": FakeConnection11},
            connection_class=FakeConnection11,
            ack_mode="manual",
        )
        conn = FakeConnection11.instances[-1]
        self.assertTrue(client.ack(frame().headers))
        self.assertEqual(conn.acked, [("ack-msg-1", "1")])

    def test_callback_exception_in_manual_mode_does_not_ack(self):
        def boom(destination, body, headers):
            raise ValueError("boom")

        client = self.make_client(ack_mode="manual", callback=boom)
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(conn.acked, [])
        self.assertEqual(client.listener.globalerrors, 1)

    def test_callback_exception_in_auto_mode_does_not_ack_by_default(self):
        def boom(destination, body, headers):
            raise ValueError("boom")

        client = self.make_client(callback=boom)
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(conn.acked, [])
        self.assertEqual(client.listener.globalerrors, 1)

    def test_callback_exception_in_auto_mode_can_ack_with_legacy_option(self):
        def boom(destination, body, headers):
            raise ValueError("boom")

        client = self.make_client(
            callback=boom,
            server={"ack_on_callback_error": True},
        )
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(conn.acked, ["ack-msg-1"])
        self.assertEqual(client.listener.globalerrors, 1)

    def test_no_callback_warns_and_auto_acks(self):
        client = self.make_client(callback=None)
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(conn.acked, ["ack-msg-1"])
        self.assertEqual(client.listener.globalmessages, 1)

    # -- send / life sign -------------------------------------------------
    def test_send_message_content_type_and_headers(self):
        client = self.make_client(subscription=[])
        conn = FakeConnection.instances[-1]
        self.assertTrue(
            client.send_message(
                "/topic/OUT",
                "hello",
                headers={"x-test": "1"},
                content_type="application/json",
            )
        )
        self.assertEqual(
            conn.sent[-1]["headers"],
            {"x-test": "1", "content-type": "application/json"},
        )
        self.assertEqual(client.sent["/topic/OUT"], 1)
        self.assertTrue(client.send_message("/topic/OUT", "plain"))
        self.assertIsNone(conn.sent[-1]["headers"])

    def test_send_message_reconnects_when_not_connected(self):
        client = self.make_client(subscription=[], auto_connect=False)
        self.assertFalse(client.is_connected())
        self.assertTrue(client.send_message("/topic/OUT", "hello"))
        self.assertEqual(len(FakeConnection.instances), 1)
        self.assertTrue(client.is_connected())
        self.assertEqual(client.sent["/topic/OUT"], 1)

    def test_send_message_failure_reconnects_and_returns_false(self):
        client = self.make_client(
            subscription=[],
            reconnect_delay=0,
        )
        conn = FakeConnection.instances[-1]
        conn.fail_send = True
        self.assertFalse(client.send_message("/topic/OUT", "hello"))
        self.assertTrue(conn.disconnected)
        self.assertEqual(client.connections, 2)
        self.assertEqual(client.sent.get("/topic/OUT", 0), 0)
        self.assertFalse(FakeConnection.instances[-1].fail_send)

    def test_send_failure_does_not_drop_new_connection_created_concurrently(self):
        client = self.make_client(subscription=[])
        old = FakeConnection.instances[-1]

        def racing_send(*args, **kwargs):
            # Simulate a reconnect worker replacing self.conn while the old
            # connection is still sending.
            client.create_connection()
            raise ConnectionError("old connection send failed")

        old.send = racing_send
        self.assertFalse(client.send_message("/topic/OUT", "hello"))
        self.assertEqual(client.connections, 2)
        self.assertIsNot(client.conn, old)
        self.assertTrue(client.is_connected())
        self.assertTrue(old.disconnected)
        self.assertTrue(old.transport_stopped)

    def test_send_message_failure_when_stopped_does_not_reconnect(self):
        stop = threading.Event()
        stop.set()
        client = self.make_client(subscription=[], auto_connect=False, stop_event=stop)
        self.assertFalse(client.send_message("/topic/OUT", "hello"))

    def test_send_life_sign_and_variables(self):
        client = self.make_client(subscription=[])
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame(destination="/topic/IN"))
        conn.listener.on_message(frame(message_id="msg-2", destination="/topic/IN"))
        self.assertTrue(client.send_message("/topic/OUT", "hello"))
        self.assertTrue(
            client.send_life_sign(variables={"platform": "test", "icon": "database"})
        )
        payload = json.loads(conn.sent[-1]["body"])
        self.assertEqual(conn.sent[-1]["destination"], "/topic/NYX_MODULE_INFO")
        self.assertEqual(conn.sent[-1]["headers"], {"content-type": "application/json"})
        self.assertEqual(payload["module"], "TEST")
        self.assertEqual(payload["version"], "1.0.0")
        self.assertEqual(payload["amqclientversion"], amq.amqclientversion)
        self.assertEqual(payload["messages"], 2)
        self.assertEqual(payload["received"], {"/topic/IN": 2})
        self.assertEqual(payload["sent"], {"/topic/OUT": 1})
        self.assertEqual(payload["platform"], "test")
        self.assertEqual(payload["icon"], "database")
        self.assertEqual(payload["error"], "OK")

    def test_life_sign_reports_errors(self):
        client = self.make_client(subscription=[])
        conn = FakeConnection.instances[-1]
        with mock.patch.object(conn, "ack", side_effect=RuntimeError("ack")):
            conn.listener.on_message(frame())
        client.heartbeaterrors = 2
        payload = client.generate_life_sign()
        self.assertEqual(payload["error"], "ERRORS")
        self.assertEqual(payload["heartbeaterrors"], 2)
        self.assertEqual(payload["errors"], 0)

    def test_send_life_sign_without_target_returns_false(self):
        client = amq.AMQClient(
            {"ip": "amqc", "port": 61613, "login": "admin", "password": "x",
             "connection_class": FakeConnection},
            {"name": "NO_LIFESIGN", "version": "1"},
            [],
        )
        self.assertFalse(client.send_life_sign())
        self.assertFalse(client.generate_life_sign()["error"] == "ERRORS")

    # -- reconnect/error hooks -------------------------------------------
    def test_heartbeat_timeout_reconnect_hook(self):
        client = self.make_client(subscription=[], reconnect_on_heartbeat=False)
        self.assertEqual(client.connections, 1)
        client.heartbeat_timeout()
        self.assertEqual(client.heartbeaterrors, 1)
        self.assertEqual(client.connections, 1)

        client2 = self.make_client(
            subscription=[], reconnect_on_heartbeat=True, reconnect_delay=0
        )
        client2.heartbeat_timeout()
        self.assertTrue(wait_until(lambda: client2.connections == 2))
        self.assertEqual(client2.heartbeaterrors, 1)
        self.assertNotEqual(
            threading.current_thread().name, "amqstompclient-reconnect"
        )

    def test_on_disconnected_reconnect_hook(self):
        client = self.make_client(subscription=[], reconnect_on_disconnect=False)
        conn = FakeConnection.instances[-1]
        conn.listener.on_disconnected()
        self.assertEqual(client.connections, 1)

        client2 = self.make_client(
            subscription=[], reconnect_on_disconnect=True, reconnect_delay=0
        )
        conn2 = FakeConnection.instances[-1]
        conn2.listener.on_disconnected()
        self.assertTrue(wait_until(lambda: client2.connections == 2))

    def test_general_error_non_fatal_and_fatal(self):
        client = self.make_client(subscription=[], exit_on_error=False)
        conn = FakeConnection.instances[-1]
        conn.listener.on_error(SimpleNamespace(body="bad"))
        self.assertEqual(client.listener.errors, 1)

        client2 = self.make_client(subscription=[], exit_on_error=True)
        conn2 = FakeConnection.instances[-1]
        with mock.patch("amqstompclient.amqstompclient.time.sleep") as sleep, \
                mock.patch("amqstompclient.amqstompclient.os._exit") as exit_mock:
            conn2.listener.on_error(SimpleNamespace(body="fatal"))
        sleep.assert_called_once_with(5)
        exit_mock.assert_called_once_with(1)

    def test_connect_with_retry_stops_on_event(self):
        stop = threading.Event()
        stop.set()
        client = amq.AMQClient(
            {"ip": "amqc", "port": 61613, "login": "admin", "password": "x",
             "connection_class": FakeConnection},
            {"name": "RETRY", "version": "1"},
            [],
            auto_connect=False,
            stop_event=stop,
        )
        self.assertIsNone(client.connect_with_retry(stop_event=stop))

    def test_connect_with_retry_succeeds_after_failure(self):
        attempts = {"count": 0}

        class FlakyConnection(FakeConnection):
            def connect(self, *args, **kwargs):
                attempts["count"] += 1
                if attempts["count"] < 3:
                    raise ConnectionError("broker unavailable")
                super().connect(*args, **kwargs)

        stop = threading.Event()
        client = amq.AMQClient(
            {"ip": "amqc", "port": 61613, "login": "admin", "password": "x",
             "connection_class": FlakyConnection},
            {"name": "RETRY", "version": "1"},
            [],
            auto_connect=False,
            stop_event=stop,
            reconnect_delay=0,
        )
        with mock.patch("amqstompclient.amqstompclient.time.sleep"):
            conn = client.connect_with_retry(stop_event=stop, initial_delay=0)
        self.assertIsNotNone(conn)
        self.assertEqual(attempts["count"], 3)
        self.assertTrue(client.is_connected())

    def test_disconnect_does_not_trigger_reconnect_on_disconnect(self):
        client = self.make_client(
            subscription=[],
            reconnect_on_disconnect=True,
            reconnect_delay=0,
        )
        conn = FakeConnection.instances[-1]
        client.disconnect()
        time.sleep(0.05)
        self.assertEqual(client.connections, 1)
        self.assertTrue(conn.disconnected)
        self.assertTrue(conn.transport_stopped)
        self.assertFalse(client._reconnect_in_progress)

    def test_create_connection_closes_old_connection_and_transport(self):
        client = self.make_client(subscription=[])
        old = FakeConnection.instances[-1]
        old.set_listener("simplelistener", old.listener)
        # Replace the connection explicitly; the old transport must be stopped.
        client.create_connection()
        self.assertTrue(old.disconnected)
        self.assertTrue(old.transport_stopped)
        self.assertTrue(old.listener_removed == "simplelistener")
        self.assertEqual(client.connections, 2)
        self.assertIsNot(client.conn, old)
        self.assertTrue(client.is_connected())

    def test_failed_create_connection_cleans_up_half_open_connection(self):
        stop = threading.Event()
        attempts = {"count": 0}

        class FailOnceConnection(FakeConnection):
            def connect(self, *args, **kwargs):
                attempts["count"] += 1
                if attempts["count"] == 1:
                    raise ConnectionError("connect failed")
                super().connect(*args, **kwargs)

        client = amq.AMQClient(
            {"ip": "amqc", "port": 61613, "login": "admin", "password": "x",
             "connection_class": FailOnceConnection},
            {"name": "FAIL", "version": "1"},
            [],
            auto_connect=False,
            stop_event=stop,
            reconnect_delay=0,
        )
        with self.assertRaises(ConnectionError):
            client.create_connection()
        failed = FailOnceConnection.instances[-1]
        self.assertTrue(failed.disconnected)
        self.assertTrue(failed.transport_stopped)
        self.assertIsNone(client.conn)
        self.assertIsNone(client.listener)
        self.assertIsNotNone(client.create_connection())
        self.assertEqual(client.connections, 1)

    def test_disconnect_cancels_pending_reconnect(self):
        client = self.make_client(
            subscription=[],
            reconnect_on_disconnect=True,
            reconnect_delay=5,
        )
        conn = FakeConnection.instances[-1]
        conn.listener.on_disconnected()
        self.assertTrue(client._reconnect_in_progress)
        client.disconnect()
        self.assertTrue(wait_until(lambda: not client._reconnect_in_progress))
        self.assertEqual(client.connections, 1)
        self.assertFalse(client.is_connected())

    def test_ack_failure_increments_ackerrors_in_life_sign(self):
        client = self.make_client(subscription=[])
        conn = FakeConnection.instances[-1]
        with mock.patch.object(conn, "ack", side_effect=RuntimeError("ack failed")):
            self.assertFalse(client.ack("ack-1"))
        payload = client.generate_life_sign()
        self.assertEqual(payload["ackerrors"], 1)
        self.assertEqual(payload["error"], "ERRORS")

    def test_send_life_sign_with_auto_connect_false_connects_first(self):
        client = self.make_client(subscription=[], auto_connect=False)
        self.assertIsNone(client.conn)
        self.assertTrue(client.send_life_sign())
        self.assertTrue(client.is_connected())
        payload = json.loads(FakeConnection.instances[-1].sent[-1]["body"])
        self.assertEqual(payload["connections"], 1)
        self.assertEqual(payload["error"], "OK")

    def test_listener_snapshot_is_consistent_copy(self):
        client = self.make_client(subscription=[])
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame(message_id="m1", destination="/topic/X"))
        snapshot = conn.listener.snapshot()
        snapshot["received"]["/topic/X"] = 99
        self.assertEqual(client.listener.received["/topic/X"], 1)
        self.assertEqual(client.listener.snapshot()["globalmessages"], 1)

    def test_disconnect_stops_transport_and_clears_state(self):
        client = self.make_client(subscription=[])
        conn = FakeConnection.instances[-1]
        client.disconnect()
        self.assertTrue(conn.disconnected)
        self.assertTrue(conn.transport_stopped)
        self.assertIsNone(client.conn)
        self.assertFalse(client.is_connected())
        # Disconnect is idempotent.
        client.disconnect()

    def test_is_connected_handles_broken_connection(self):
        client = self.make_client(subscription=[])
        client.conn = SimpleNamespace(is_connected=lambda: (_ for _ in ()).throw(RuntimeError("x")))
        self.assertFalse(client.is_connected())
        client.conn = SimpleNamespace()
        self.assertTrue(client.is_connected())


if __name__ == "__main__":
    unittest.main()
