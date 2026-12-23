"""Optional ActiveMQ integration tests.

These tests need a real broker and are skipped unless ``AMQ_INTEGRATION_TESTS=1``
is set.  Broker connection variables: ``AMQ_HOST`` (default localhost),
``AMQ_PORT`` (default 61613), ``AMQ_LOGIN`` (default admin) and
``AMQ_PASSWORD``.
"""

import os
import time
import unittest
import uuid

from amqstompclient import amqstompclient


RUN_INTEGRATION = os.getenv("AMQ_INTEGRATION_TESTS") == "1"
AMQ_HOST = os.getenv("AMQ_HOST", "localhost")
AMQ_PORT = int(os.getenv("AMQ_PORT", "61613"))
AMQ_LOGIN = os.getenv("AMQ_LOGIN", "admin")
AMQ_PASSWORD = os.getenv("AMQ_PASSWORD", "")


@unittest.skipUnless(
    RUN_INTEGRATION and AMQ_PASSWORD,
    "set AMQ_INTEGRATION_TESTS=1 and AMQ_HOST/PORT/LOGIN/PASSWORD to run broker tests",
)
class IntegrationTests(unittest.TestCase):
    def make_server(self):
        return {
            "ip": AMQ_HOST,
            "port": AMQ_PORT,
            "login": AMQ_LOGIN,
            "password": AMQ_PASSWORD,
            "heartbeats": (2000, 3000),
            "connection_class": amqstompclient.stomp.Connection12
            if hasattr(amqstompclient, "stomp") else None,
            "exit_on_error": False,
        }

    def test_send_receive_callback(self):
        received = []
        destination = "/queue/AMQSTOMPCLIENT_TEST_" + uuid.uuid4().hex
        client = amqstompclient.AMQClient(
            self.make_server(),
            {"name": "AMQSTOMPCLIENT_TEST", "version": "test"},
            [destination],
            callback=lambda dest, body, headers: received.append((dest, body)),
            auto_connect=False,
        )
        try:
            client.connect_with_retry(initial_delay=0.2)
            self.assertTrue(client.send_message(destination, "hello"))
            deadline = time.time() + 5
            while time.time() < deadline and not received:
                time.sleep(0.1)
            self.assertEqual(received, [(destination, b"hello")])
        finally:
            client.disconnect()

    def test_manual_ack(self):
        received = []
        destination = "/queue/AMQSTOMPCLIENT_MANUAL_" + uuid.uuid4().hex
        client = amqstompclient.AMQClient(
            self.make_server(),
            {"name": "AMQSTOMPCLIENT_TEST", "version": "test"},
            [destination],
            callback=lambda dest, body, headers: received.append(headers),
            ack_mode="manual",
            auto_connect=False,
        )
        try:
            client.connect_with_retry(initial_delay=0.2)
            self.assertTrue(client.send_message(destination, "manual"))
            deadline = time.time() + 5
            while time.time() < deadline and not received:
                time.sleep(0.1)
            self.assertEqual(len(received), 1)
            self.assertTrue(client.ack(received[0]))
        finally:
            client.disconnect()


if __name__ == "__main__":
    unittest.main()
