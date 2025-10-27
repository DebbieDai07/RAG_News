from __future__ import annotations
import asyncio
import json
from confluent_kafka import Producer
from .config import KAFKA_BOOTSTRAP, TASK_TOPIC, BILLS, REQUIRED_QUESTIONS
from .schema import Task
from .utils_logging import get_logger

log = get_logger("controller")

conf = {"security.protocol": "PLAINTEXT", 
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "security.protocol": "PLAINTEXT",
}
producer = Producer(conf)

async def main():
    log.info("Publishing tasks...")
    for bill in BILLS:
        for q in REQUIRED_QUESTIONS:
            task = Task(bill_id=bill, question_id=q)
            producer.produce(TASK_TOPIC, key=bill.encode(), value=json.dumps(task.model_dump()).encode())
    producer.flush()
    log.info("All tasks published. Start workers in separate processes.")

if __name__ == "__main__":
    asyncio.run(main())
