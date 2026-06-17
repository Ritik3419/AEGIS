import asyncio
import threading
import time
from micro_kafka import MicroKafkaBroker
from kafka_client import MockKafkaProducer, MockKafkaConsumer

def test_streaming():
    print("Starting streaming test...")
    # 1. Start Broker on a test port (e.g. 9093 to avoid port conflicts)
    port = 9093
    broker = MicroKafkaBroker(port=port)
    
    loop = asyncio.new_event_loop()
    def run_broker():
        asyncio.set_event_loop(loop)
        loop.run_until_complete(broker.start())

    t = threading.Thread(target=run_broker, daemon=True)
    t.start()
    
    # Wait for broker to start
    time.sleep(0.5)
    
    # 2. Instantiate Producer & Consumer pointing to the test broker
    producer = MockKafkaProducer(bootstrap_servers=[f"localhost:{port}"])
    consumer = MockKafkaConsumer("test-topic", bootstrap_servers=[f"localhost:{port}"])
    
    # Wait for subscription registration
    time.sleep(0.2)
    
    # 3. Produce a message
    test_payload = {"transaction_id": "tx_12345", "amount": 99.95, "currency": "USD"}
    print(f"Producing message: {test_payload}")
    producer.send("test-topic", test_payload)
    
    # 4. Consume the message
    print("Polling for message...")
    received_msg = consumer.poll(timeout=2.0)
    
    assert received_msg is not None, "Failed to receive message"
    assert received_msg.topic() == "test-topic", "Received message has incorrect topic"
    assert received_msg.value() == test_payload, f"Payload mismatch: {received_msg.value()} != {test_payload}"
    
    print(f"Success! Message received: Topic={received_msg.topic()}, Value={received_msg.value()}")
    
    # 5. Cleanup
    producer.close()
    consumer.close()
    
    # Stop the event loop running the broker
    loop.call_soon_threadsafe(loop.stop)
    t.join(timeout=1.0)
    print("Streaming test completed successfully!")

if __name__ == "__main__":
    test_streaming()
