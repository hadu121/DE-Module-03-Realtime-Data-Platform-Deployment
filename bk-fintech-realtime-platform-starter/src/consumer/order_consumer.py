import argparse
import base64
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException

from src.common.serialization import deserialize_event
from src.common.validation import ValidationError, validate_order_created

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("order_consumer")


class OrderConsumer:
    """Kafka Consumer implementing strict manual commit and quarantine envelope routing."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topic: str = "order-events",
        output_dir: str = "data",
        crash_after_write_event_id: Optional[str] = None,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topic = topic
        self.output_dir = Path(output_dir)
        self.crash_after_write_event_id = crash_after_write_event_id

        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.processed_path = self.output_dir / "processed.jsonl"
        self.quarantine_path = self.output_dir / "quarantine.jsonl"

        self.conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        self.consumer = Consumer(self.conf)
        self.running = True

    def _append_to_file(self, file_path: Path, data: Dict[str, Any]) -> None:
        """Appends a single JSON envelope to JSONL and calls fsync for disk durability."""
        line = json.dumps(data, ensure_ascii=False) + "\n"
        with open(file_path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

    def _build_quarantine_envelope(self, msg: Any, error_type: str, reason: str) -> Dict[str, Any]:
        raw_value = msg.value()
        raw_bytes = raw_value if isinstance(raw_value, (bytes, bytearray)) else b""
        key_bytes = msg.key()
        key_str = key_bytes.decode("utf-8", errors="replace") if isinstance(key_bytes, (bytes, bytearray)) else None

        return {
            "quarantined_at": datetime.now(timezone.utc).isoformat(),
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "key": key_str,
            "error_type": error_type,
            "reason": reason,
            "payload_base64": base64.b64encode(bytes(raw_bytes)).decode("ascii"),
        }

    def process_message(self, msg: Any) -> bool:
        """Processes a single Kafka message.

        Returns True if offset should be committed, False if infrastructure error.
        """
        raw_value = msg.value()

        try:
            event = deserialize_event(raw_value)
            validate_order_created(event)
        except (ValueError, TypeError) as exc:
            envelope = self._build_quarantine_envelope(msg, "DESERIALIZATION_ERROR", str(exc))
            self._append_to_file(self.quarantine_path, envelope)
            logger.warning("[QUARANTINED] offset=%s reason=%s", msg.offset(), exc)
            self.consumer.commit(message=msg, asynchronous=False)
            logger.info("[OFFSET_COMMITTED] offset=%s (quarantine)", msg.offset())
            return True
        except ValidationError as exc:
            envelope = self._build_quarantine_envelope(msg, exc.error_type, str(exc))
            self._append_to_file(self.quarantine_path, envelope)
            logger.warning("[QUARANTINED] offset=%s type=%s reason=%s", msg.offset(), exc.error_type, exc)
            self.consumer.commit(message=msg, asynchronous=False)
            logger.info("[OFFSET_COMMITTED] offset=%s (quarantine)", msg.offset())
            return True

        self._append_to_file(self.processed_path, event)
        event_id = event.get("event_id") or event.get("payload", {}).get("order_id")
        logger.info("[PERSISTED] event_id=%s partition=%s offset=%s", event_id, msg.partition(), msg.offset())

        if self.crash_after_write_event_id and event_id == self.crash_after_write_event_id:
            logger.critical("[CRASH_SIMULATED] Exiting with code 42 before commit for event_id=%s", event_id)
            sys.exit(42)

        try:
            self.consumer.commit(message=msg, asynchronous=False)
        except KafkaException as exc:
            logger.error("[COMMIT_FAILED] offset=%s error=%s", msg.offset(), exc)
            return False

        logger.info("[OFFSET_COMMITTED] event_id=%s partition=%s offset=%s", event_id, msg.partition(), msg.offset())
        return True

    def start(self, max_records: Optional[int] = None, idle_timeout: float = 15.0) -> None:
        self.consumer.subscribe([self.topic])
        logger.info("Consumer group '%s' subscribed to topic '%s'. Listening...", self.group_id, self.topic)

        processed_count = 0
        last_message_time = time.monotonic()

        try:
            while self.running:
                if max_records is not None and processed_count >= max_records:
                    logger.info("Reached max_records=%s. Stopping consumer.", max_records)
                    break

                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    if idle_timeout is not None and (time.monotonic() - last_message_time) >= idle_timeout:
                        logger.info("Idle timeout (%.1fs) reached. Stopping consumer.", idle_timeout)
                        break
                    continue

                if msg.error():
                    err = msg.error()
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Consumer error: %s", err)
                    break

                last_message_time = time.monotonic()
                ok = self.process_message(msg)
                if not ok:
                    logger.error("Infrastructure failure during message processing. Stopping before next commit.")
                    break

                processed_count += 1
        finally:
            self.consumer.close()
            logger.info("Consumer closed.")


def main():
    parser = argparse.ArgumentParser(description="Consume OrderCreated events and append to JSONL.")
    parser.add_argument("--group", type=str, required=True)
    parser.add_argument("--output-dir", type=str, default="data")
    parser.add_argument("--topic", type=str, default="order-events")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092")
    parser.add_argument("--crash-after-write-event-id", type=str, default=None)
    parser.add_argument("--max-records", type=int, default=None)

    args = parser.parse_args()
    consumer = OrderConsumer(
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group,
        topic=args.topic,
        output_dir=args.output_dir,
        crash_after_write_event_id=args.crash_after_write_event_id,
    )
    consumer.start(max_records=args.max_records)


if __name__ == "__main__":
    main()