# amqstompclient

A stomp client in python3 for ActiveMQ using the stomp.py library. The client reconnects automatically when ActiveMQ misses heartbeats.
As of version 2.0 it is linked against stomp.py 8

## Example 1:
```python
from amqstompclient import amqstompclient
import logging
import time

logging.basicConfig(level=logging.INFO, format='%(asctime)s.%(msecs)03d %(levelname)s %(module)s - %(funcName)s: %(message)s', datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger()

server={"ip":"127.0.0.1","port":"61613","login":"admin","password":"*****","heartbeats":(30000,30000)}

conn=amqstompclient.AMQClient(server
      , {"name":"TEST","version":"1.0.0","lifesign":"/topic/COUCOU"}
      ,["/queue/QTEST1","/queue/QTEST2","/topic/TTEST1","/topic/TTEST2"])        

while True:
    time.sleep(5)
    conn.send_life_sign()
```

## Example 2:
Using a message received callback.
```python
from amqstompclient import amqstompclient
import logging
import time

def callback(destination, message,headers):
    logger.info("Received:"+message)
    conn.send_message("/topic/TTEST2","FROMCALLBACK")


logging.basicConfig(level=logging.INFO, format='%(asctime)s.%(msecs)03d %(levelname)s %(module)s - %(funcName)s: %(message)s', datefmt="%Y-%m-%d %H:%M:%S")
logger = logging.getLogger()

server={"ip":"127.0.0.1","port":"61613","login":"admin","password":"*****","heartbeats":(30000,30000)}

conn=amqstompclient.AMQClient(server
        , {"name":"TEST","version":"1.0.0","lifesign":"/topic/HELLO"}
        ,["/queue/QTEST1","/queue/QTEST2","/topic/HELLO"]
        ,callback=callback)        

while True:
    time.sleep(5)
    conn.send_life_sign()
```

![AMQC](https://github.com/snuids/amqstompclient/raw/master/images/AMQC1.jpg)


## Early Ack

It is possible to set earlyack to True in order to ack the message before calling the callback. This way, the message will not be rolled back if the callback fails.

{"ip":activemq_address,"port":activemq_port,"login":activemq_user,
            "password":activemq_password,"heartbeats":(30000,30000),"earlyack":True}

## Version 2.1 — batching, manual ack and transport options

The client accepts additional options (constructor keyword arguments or keys
in the `server` dictionary):

```python
server = {
    "ip": "amqc",
    "port": 61613,
    "login": "admin",
    "password": "*****",
    "heartbeats": (2000, 3000),       # seconds or stomp.py tuples
    "prefetch_size": 200,             # ActiveMQ activemq.prefetchSize
    "ack_mode": "manual",             # auto | early | manual
    "connection_class": stomp.Connection12,
    "connection_kwargs": {"timeout": 10, "reconnect_attempts_max": 1},
    "reconnect_on_disconnect": False,
    "reconnect_on_heartbeat": False,
    "exit_on_error": False,
}

client = amqstompclient.AMQClient(
    server,
    {"name": "MY_FEEDER", "version": "1.0.0", "lifesign": "/topic/NYX_MODULE_INFO"},
    ["/topic/NYX_AIRPORT_FLI_JSON"],
    callback=on_message,              # callback(destination, body, headers)
    heart_beat_receive_scale=10,
    auto_connect=False,
    stop_event=stop_event,
)

client.connect_with_retry(stop_event)
# callback stores (body, headers) in its queue without acknowledging yet:
client.ack(headers)                   # only after DB/Elasticsearch commit
```

* `ack_mode="auto"` (default): ack after the callback returns — historical
  behaviour.
* `ack_mode="early"` or `server["earlyack"] = True`: ack before the callback.
* `ack_mode="manual"`: no automatic ack; call `client.ack(headers)` once the
  message has actually been processed/committed. Ideal for batch
  consumers that must not lose messages when a flush fails.
* `prefetch_size` controls `activemq.prefetchSize` (was hardcoded to `1`).
* `connection_class` / `connection_kwargs` allow STOMP 1.2 (`Connection12`),
  `auto_decode=False`, timeouts, etc.
* `exit_on_error=False` makes broker errors non-fatal (managed services can
  count `client.listener.errors` and reconnect on their own).
* `connect_with_retry(stop_event)` provides exponential reconnect backoff;
  `disconnect()` closes both the connection and its transport.
