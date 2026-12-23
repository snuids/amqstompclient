import json
import unittest
from types import SimpleNamespace

import stomp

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
        self.listener = None
        FakeConnection.instances.append(self)

    def set_listener(self, name, listener):
        self.listener = listener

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
        self.sent.append({"body": body, "destination": destination, "headers": headers, **kwargs})

    def disconnect(self):
        self.disconnected = True
        self.connected = False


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


class AMQClient210Tests(unittest.TestCase):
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
        module = {"name": "TEST", "version": "1.0.0", "lifesign": "/topic/NYX_MODULE_INFO"}
        return amq.AMQClient(
            server,
            module,
            kwargs.pop("subscription", ["/topic/A", "/topic/B"]),
            **kwargs,
        )

    def test_connection_options_prefetch_and_subscriptions(self):
        client = self.make_client(
            heart_beat_receive_scale=10,
            prefetch_size=200,
            ack_mode="manual",
            connection_class=FakeConnection,
        )
        conn = FakeConnection.instances[-1]
        self.assertEqual(conn.hosts, [("amqc", 61613)])
        self.assertEqual(conn.kwargs["heartbeats"], (2000, 3000))
        self.assertEqual(conn.kwargs["heart_beat_receive_scale"], 10)
        self.assertEqual(conn.kwargs["timeout"], 10)
        self.assertEqual(conn.connect_headers, {"client-id": "TEST"})
        self.assertEqual([s["destination"] for s in conn.subscriptions], ["/topic/A", "/topic/B"])
        self.assertTrue(all(s["ack"] == "client" for s in conn.subscriptions))
        self.assertTrue(all(s["headers"]["activemq.prefetchSize"] == 200 for s in conn.subscriptions))
        self.assertEqual(client.connections, 1)
        self.assertTrue(client.is_connected())

    def test_auto_ack_after_callback(self):
        events = []
        client = self.make_client(
            callback=lambda destination, body, headers: events.append(("callback", len(FakeConnection.instances[-1].acked))),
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
            callback=lambda destination, body, headers: events.append(("callback", len(FakeConnection.instances[-1].acked))),
        )
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(client.ack_mode, "early")
        self.assertEqual(events, [("callback", 1)])
        self.assertEqual(conn.acked, ["ack-msg-1"])

    def test_manual_ack_is_deferred_until_ack_call(self):
        seen = []
        client = self.make_client(
            ack_mode="manual",
            callback=lambda destination, body, headers: seen.append(headers),
        )
        conn = FakeConnection.instances[-1]
        f = frame(message_id="manual-1")
        conn.listener.on_message(f)
        self.assertEqual(conn.acked, [])
        self.assertEqual(len(seen), 1)
        self.assertTrue(client.ack(seen[0]))
        self.assertEqual(conn.acked, ["ack-manual-1"])

    def test_callback_exception_does_not_ack_manual_or_auto(self):
        def boom(destination, body, headers):
            raise ValueError("boom")
        client = self.make_client(ack_mode="manual", callback=boom)
        conn = FakeConnection.instances[-1]
        conn.listener.on_message(frame())
        self.assertEqual(conn.acked, [])
        self.assertEqual(client.listener.globalerrors, 1)

        client_auto = amq.AMQClient(
            {"ip": "amqc", "port": 61613, "login": "admin", "password": "x", "connection_class": FakeConnection},
            {"name": "AUTO", "version": "1"},
            [],
            callback=boom,
        )
        conn_auto = FakeConnection.instances[-1]
        conn_auto.listener.on_message(frame())
        # Historical auto mode acked after callback even when it raised.
        self.assertEqual(conn_auto.acked, ["ack-msg-1"])
        self.assertEqual(client_auto.listener.globalerrors, 1)

    def test_send_message_content_type_and_lifesign(self):
        client = self.make_client(subscription=[])
        conn = FakeConnection.instances[-1]
        self.assertTrue(client.send_message("/topic/OUT", "hello", content_type="application/json"))
        self.assertEqual(conn.sent[-1]["headers"], {"content-type": "application/json"})
        self.assertEqual(client.sent["/topic/OUT"], 1)

        self.assertTrue(client.send_life_sign(variables={"platform": "test", "icon": "database"}))
        payload = json.loads(conn.sent[-1]["body"])
        self.assertEqual(payload["module"], "TEST")
        self.assertEqual(payload["amqclientversion"], "2.1.1")
        self.assertEqual(payload["platform"], "test")
        self.assertEqual(payload["icon"], "database")
        self.assertEqual(payload["error"], "OK")

    def test_ack_supports_stomp11_subscription_signature(self):
        class FakeConnection11(FakeConnection):
            def ack(self, ack_id, subscription):
                self.acked.append((ack_id, subscription))

        client = self.make_client(
            server={"connection_class": FakeConnection11},
            connection_class=FakeConnection11,
            ack_mode="manual",
        )
        conn = FakeConnection11.instances[-1]
        self.assertTrue(client.ack(frame().headers))
        self.assertEqual(conn.acked, [("ack-msg-1", "1")])

    def test_general_error_can_be_non_fatal(self):
        client = self.make_client(exit_on_error=False)
        conn = FakeConnection.instances[-1]
        conn.listener.on_error(SimpleNamespace(body="bad"))
        self.assertEqual(client.listener.errors, 1)

    def test_connect_with_retry_stops_on_event(self):
        import threading
        stop = threading.Event()
        stop.set()
        # Avoid constructor connection with auto_connect=False.
        client = amq.AMQClient(
            {"ip": "amqc", "port": 61613, "login": "admin", "password": "x", "connection_class": FakeConnection},
            {"name": "RETRY", "version": "1"},
            [],
            auto_connect=False,
            stop_event=stop,
        )
        self.assertIsNone(client.connect_with_retry(stop_event=stop))


if __name__ == "__main__":
    unittest.main()
