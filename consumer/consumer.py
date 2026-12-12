import argparse 
import json 
import logging 
from typing import Optional 

from confluent_kafka import Consumer, KafkaError, KafkaException 

logger = logging.getLogger(__name__)

DEFAULT_BOOTSTRAP = "localhost:9092"
DOCKER_BOOTSTRAP  = "broker:29092"

def build_consumer_config(
    bootstrap_servers: str = DEFAULT_BOOTSTRAP,
    group_id: str = "airflow-pipeline-consumer",
    auto_offset_reset: str = "earliest"
) -> dict:
    return {
        "bootrstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": auto_offset_reset,
        "enable.auto.commit": False, # manual commit
        "session.timeout.ms": 30000,
        "max.poll.interval.ms": 300000,
    }

def consume_messages(
    topic: str, 
    max_messages: int = 500, 
    timeout_seconds: float = 10.0,
    bootstrap_servers: str = DEFAULT_BOOTSTRAP,
    group_id: Optional[str] = None,
) -> list[dict]: 
    """
    It stops when :
    - It reaches max_messages,
    - No more messages per timeout_seconds
    - When it reaches the end of partition (EOF)

    Returns: 
        List of dict (Payload deserialized JSON)
    """

    if group_id is None: 
        group_id = f"airflow-{topic}-consumer"

    config = build_consumer_config(
        bootstrap_servers=bootstrap_servers,
        group_id=group_id
    )

    consumer = Consumer(config)
    messages = []
    consecutive_timeouts = 0
    max_timeouts = 3

    logger.info(f"Connection to {bootstrap_servers}, topic: {topic} ")

    try:
        consumer.subscribe([topic])

        while len(messages) < max_messages:
            msg = consumer.poll(timeout=timeout_seconds / max_timeouts)

            if msg is None:
                consecutive_timeouts += 1
                logger.debug(f"Poll timeout {consecutive_timeouts}/{max_timeouts}")
                if consecutive_timeouts >= max_timeouts:
                    logger.info("Stop: no new messages")
                    break
                continue

            consecutive_timeouts = 0

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_OEF:
                    logger.info(f"End of parition reached: {msg.partition()}")
                    continue
                raise KafkaException(msg.error())
            
            try:
                payload = json.loads(msg.value().decode("utf-8"))
                payload["_kafka_meta"] = {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "key": msg.key().decode("utf-8") if msg.key() else None,
                }
                messages.append(payload)
            except (json.JSONDecodeError, UnicodeDecodeError) as e:
                logger.warning(f"Wrong message ignored: {e}")

        consumer.commit(asynchronous=False)
        logger.info(f"Read and committed {len(messages)} messages from '{topic}'")
    
    finally:
        consumer.close()

    return messages
    


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    parser = argparse.ArgumentParser(description="Test consumer Kafka")
    parser.add_argument("--topic", default="orders", choices=["orders", "users", "inventory"])
    parser.add_argument("--max-messages", type=int, default=10)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    args = parser.parse_args()

    msgs = consume_messages(
        topic=args.topic,
        max_messages=args.max_messages,
        bootstrap_servers=args.bootstrap,
    )