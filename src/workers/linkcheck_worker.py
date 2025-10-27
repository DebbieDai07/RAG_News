from __future__ import annotations
import asyncio
from confluent_kafka import Consumer
try:
    from ..config import KAFKA_BOOTSTRAP, ANSWER_TOPIC, DB_PATH
    from ..schema import Answer
    from ..db import State
    from ..utils_logging import get_logger
except Exception:  
    from src.config import KAFKA_BOOTSTRAP, ANSWER_TOPIC
    from src.schema import Answer
    from src.db import State
    from src.utils_logging import get_logger

import httpx

log = get_logger("linkcheck_worker")

c_conf = {"security.protocol": "PLAINTEXT", 
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "linkcheck-workers",
    "auto.offset.reset": "earliest",
}

async def url_ok(url: str) -> bool:
    try:
        async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
            r = await client.get(url)
            return r.status_code == 200
    except Exception:
        return False

async def run():
    state = State(DB_PATH)
    consumer = Consumer(c_conf)
    consumer.subscribe([ANSWER_TOPIC])
    log.info("Link-check worker started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error(msg.error())
                continue
            ans = Answer.model_validate_json(msg.value())
            fixed_links = []
            for u in ans.links:
                if await url_ok(u):
                    fixed_links.append(u)
            ans.links = fixed_links
            state.upsert_answer(ans)
            consumer.commit(msg, asynchronous=False)
            log.info("Link-checked & saved bill=%s q=%s links=%d",
                ans.bill_id, ans.question_id, len(ans.links))
    finally:
        consumer.close()

if __name__ == "__main__":
    asyncio.run(run())
