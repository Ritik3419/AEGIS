import asyncio
import json
import logging
from collections import defaultdict

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("MicroKafka")

class MicroKafkaBroker:
    def __init__(self, host="127.0.0.1", port=9092):
        self.host = host
        self.port = port
        self.subscribers = defaultdict(set)  # topic -> set of writer queues
        self.history = defaultdict(list)     # topic -> list of last 100 messages
        self.max_history = 100

    async def handle_client(self, reader, writer):
        addr = writer.get_extra_info("peername")
        logger.info(f"New client connected from {addr}")
        subscribed_topics = set()
        queue = asyncio.Queue()

        # Task to forward queued messages to the client
        async def writer_task():
            try:
                while True:
                    message = await queue.get()
                    writer.write((message + "\n").encode("utf-8"))
                    await writer.drain()
                    queue.task_done()
            except asyncio.CancelledError:
                pass
            except Exception as e:
                logger.error(f"Error in client writer {addr}: {e}")

        w_task = asyncio.create_task(writer_task())

        try:
            while True:
                data = await reader.readline()
                if not data:
                    break
                
                line = data.decode("utf-8").strip()
                if not line:
                    continue

                try:
                    payload = json.loads(line)
                except json.JSONDecodeError:
                    logger.warning(f"Received invalid JSON from {addr}: {line[:100]}")
                    continue

                action = payload.get("action")
                topic = payload.get("topic")

                if not action or not topic:
                    logger.warning(f"Missing action or topic in payload: {payload}")
                    continue

                if action == "produce" or action == "produce_batch":
                    value = payload.get("value")
                    msg_id = payload.get("msg_id")
                    message_data = {
                        "topic": topic,
                        "value": value,
                        "msg_id": msg_id,
                        "is_batch": (action == "produce_batch")
                    }
                    message_str = json.dumps(message_data)

                    # Store in history
                    self.history[topic].append(message_str)
                    if len(self.history[topic]) > self.max_history:
                        self.history[topic].pop(0)

                    # Broadcast to subscribers
                    subs = list(self.subscribers[topic])
                    if subs:
                        logger.debug(f"Broadcasting to {len(subs)} subscribers on topic '{topic}' [batch={action == 'produce_batch'}]")
                        for sub_q in subs:
                            await sub_q.put(message_str)

                elif action == "subscribe":
                    logger.info(f"Client {addr} subscribing to topic: {topic}")
                    self.subscribers[topic].add(queue)
                    subscribed_topics.add(topic)

                    # Replay history to this new subscriber so it gets caught up
                    for historic_msg in self.history[topic]:
                        await queue.put(historic_msg)

        except Exception as e:
            logger.error(f"Connection error with client {addr}: {e}")
        finally:
            # Cleanup
            w_task.cancel()
            for topic in subscribed_topics:
                if queue in self.subscribers[topic]:
                    self.subscribers[topic].remove(queue)
            logger.info(f"Client {addr} disconnected")
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def start(self):
        server = await asyncio.start_server(self.handle_client, self.host, self.port)
        logger.info(f"Micro-Kafka Broker started on {self.host}:{self.port}")
        async with server:
            await server.serve_forever()

if __name__ == "__main__":
    broker = MicroKafkaBroker()
    try:
        asyncio.run(broker.start())
    except KeyboardInterrupt:
        logger.info("Broker stopped by user")
