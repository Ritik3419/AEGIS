import socket
import json
import select
import time
from collections import deque

class MockKafkaProducer:
    def __init__(self, bootstrap_servers=None):
        if bootstrap_servers is None:
            bootstrap_servers = ["localhost:9092"]
        server = bootstrap_servers[0]
        self.host, port_str = server.split(":")
        self.port = int(port_str)
        self.sock = None
        self._connect()

    def _connect(self):
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.connect((self.host, self.port))
            # Set small TCP nodelay for real-time responsiveness
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception as e:
            print(f"[MockKafkaProducer] Connection failed: {e}")
            self.sock = None

    def send(self, topic, value):
        if not self.sock:
            self._connect()
            if not self.sock:
                print("[MockKafkaProducer] No active broker connection. Message dropped.")
                return
        is_batch = isinstance(value, list)
        payload = {
            "action": "produce_batch" if is_batch else "produce",
            "topic": topic,
            "value": value
        }
        try:
            message = json.dumps(payload) + "\n"
            self.sock.sendall(message.encode("utf-8"))
        except Exception as e:
            print(f"[MockKafkaProducer] Send error: {e}")
            self.sock = None  # Force reconnect next time

    def flush(self):
        # Emulate flush behavior
        pass

    def close(self):
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None


class MockMessage:
    def __init__(self, topic, value):
        self._topic = topic
        self._value = value

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def error(self):
        return None


class MockKafkaConsumer:
    def __init__(self, *topics, bootstrap_servers=None, group_id=None):
        if bootstrap_servers is None:
            bootstrap_servers = ["localhost:9092"]
        server = bootstrap_servers[0]
        self.host, port_str = server.split(":")
        self.port = int(port_str)
        self.sock = None
        self.buffer = ""
        self.topics = list(topics)
        self.msg_queue = deque()
        self._connect()

    def _connect(self):
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.connect((self.host, self.port))
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            for topic in self.topics:
                self._send_subscribe(topic)
        except Exception as e:
            print(f"[MockKafkaConsumer] Connection failed: {e}")
            self.sock = None

    def _send_subscribe(self, topic):
        if not self.sock:
            return
        payload = {
            "action": "subscribe",
            "topic": topic
        }
        try:
            message = json.dumps(payload) + "\n"
            self.sock.sendall(message.encode("utf-8"))
        except Exception as e:
            print(f"[MockKafkaConsumer] Subscription failed for '{topic}': {e}")
            self.sock = None

    def subscribe(self, topics):
        if isinstance(topics, str):
            topics = [topics]
        self.topics.extend(topics)
        if self.sock:
            for topic in topics:
                self._send_subscribe(topic)
        else:
            self._connect()

    def poll(self, timeout=1.0):
        """
        Polls for a single message.
        Matches confluent_kafka.Consumer.poll() signature.
        """
        if self.msg_queue:
            return self.msg_queue.popleft()

        if not self.sock:
            self._connect()
            if not self.sock:
                time.sleep(timeout)
                return None

        # Wait for data or timeout
        ready_to_read, _, _ = select.select([self.sock], [], [], timeout)
        if not ready_to_read:
            return None

        try:
            data = self.sock.recv(65536)
            if not data:
                print("[MockKafkaConsumer] Broker disconnected.")
                self.sock = None
                return None
            
            self.buffer += data.decode("utf-8")
        except Exception as e:
            print(f"[MockKafkaConsumer] Read error: {e}")
            self.sock = None
            return None

        while "\n" in self.buffer:
            line, self.buffer = self.buffer.split("\n", 1)
            line = line.strip()
            if not line:
                continue
            try:
                msg_payload = json.loads(line)
                msg_val = msg_payload.get("value")
                msg_topic = msg_payload.get("topic")
                self.msg_queue.append(MockMessage(msg_topic, msg_val))
            except Exception as e:
                print(f"[MockKafkaConsumer] Failed to parse message JSON: {e}")

        if self.msg_queue:
            return self.msg_queue.popleft()
        
        return None

    def close(self):
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None
