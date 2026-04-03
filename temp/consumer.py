"""
=============================================================
  KAFKA CONSUMER — Utility per Airflow DAG
=============================================================
  Questo modulo viene importato dal DAG Airflow.
  Può anche essere usato standalone per test:

    python consumer.py --topic orders --max-messages 100

  Legge N messaggi da un topic Kafka e li restituisce
  come lista di dict pronti per essere serializzati.
=============================================================
"""

import argparse
import json
import logging
from typing import Optional

from confluent_kafka import Consumer, KafkaError, KafkaException

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------
# Configurazione default (usata in Airflow tramite env vars)
# ------------------------------------------------------------------

DEFAULT_BOOTSTRAP = "localhost:9092"   # dall'host locale
DOCKER_BOOTSTRAP  = "broker:29092"     # dall'interno di Docker


def build_consumer_config(
    bootstrap_servers: str = DEFAULT_BOOTSTRAP,
    group_id: str = "airflow-pipeline-consumer",
    auto_offset_reset: str = "earliest",
) -> dict:
    return {
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": auto_offset_reset,
        "enable.auto.commit": False,      # commit manuale per sicurezza
        "session.timeout.ms": 30000,
        "max.poll.interval.ms": 300000,
    }


# ------------------------------------------------------------------
# Funzione principale di consumo
# ------------------------------------------------------------------

def consume_messages(
    topic: str,
    max_messages: int = 500,
    timeout_seconds: float = 10.0,
    bootstrap_servers: str = DEFAULT_BOOTSTRAP,
    group_id: Optional[str] = None,
) -> list[dict]:
    """
    Legge fino a max_messages dal topic specificato.

    Strategia di terminazione:
      - Si ferma quando raggiunge max_messages
      - Si ferma se non arrivano nuovi messaggi per timeout_seconds
      - Si ferma se raggiunge la fine della partizione (EOF)

    Returns:
        Lista di dict (payload JSON deserializzato)
    """
    if group_id is None:
        group_id = f"airflow-{topic}-consumer"

    config = build_consumer_config(
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
    )

    consumer = Consumer(config)
    messages = []
    consecutive_timeouts = 0
    max_timeouts = 3  # stop dopo 3 poll consecutivi vuoti

    logger.info(f"Connessione a {bootstrap_servers}, topic: {topic}")

    try:
        consumer.subscribe([topic])

        while len(messages) < max_messages:
            msg = consumer.poll(timeout=timeout_seconds / max_timeouts)

            if msg is None:
                consecutive_timeouts += 1
                logger.debug(f"Poll timeout {consecutive_timeouts}/{max_timeouts}")
                if consecutive_timeouts >= max_timeouts:
                    logger.info("Stop: nessun nuovo messaggio")
                    break
                continue

            consecutive_timeouts = 0

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.info(f"Raggiunta fine partizione {msg.partition()}")
                    continue
                raise KafkaException(msg.error())

            # Deserializza il payload JSON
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
                logger.warning(f"Messaggio malformato ignorato: {e}")

        # Commit degli offset dopo lettura riuscita
        consumer.commit(asynchronous=False)
        logger.info(f"Letti e committati {len(messages)} messaggi da '{topic}'")

    finally:
        consumer.close()

    return messages


# ------------------------------------------------------------------
# Funzione batch per tutti e tre i topic (usata dal DAG)
# ------------------------------------------------------------------

def consume_all_topics(
    max_messages_per_topic: int = 500,
    bootstrap_servers: str = DOCKER_BOOTSTRAP,
) -> dict[str, list[dict]]:
    """
    Legge da tutti i topic e restituisce un dict:
    {
        "orders":    [...],
        "users":     [...],
        "inventory": [...]
    }
    """
    topics = ["orders", "users", "inventory"]
    result = {}
    for topic in topics:
        result[topic] = consume_messages(
            topic=topic,
            max_messages=max_messages_per_topic,
            bootstrap_servers=bootstrap_servers,
        )
        logger.info(f"  {topic}: {len(result[topic])} messaggi")
    return result


# ------------------------------------------------------------------
# CLI per test standalone
# ------------------------------------------------------------------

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

    print(f"\nRicevuti {len(msgs)} messaggi da '{args.topic}':")
    for i, m in enumerate(msgs[:3], 1):
        print(f"\n--- Messaggio {i} ---")
        print(json.dumps(m, indent=2, ensure_ascii=False, default=str))

    if len(msgs) > 3:
        print(f"\n... e altri {len(msgs) - 3} messaggi.")