
from __future__ import annotations
import asyncio, orjson
from confluent_kafka import Consumer
try:
    from ..config import KAFKA_BOOTSTRAP, ANSWER_TOPIC, OUTPUT_PATH, BILLS, DB_PATH
    from ..schema import Answer, Article
    from ..db import State
    from ..llm import ollama_complete, build_article_prompt
    from ..utils_logging import get_logger
    from .. import congress_api as capi
except Exception:  # pragma: no cover
    from src.config import KAFKA_BOOTSTRAP, ANSWER_TOPIC, OUTPUT_PATH, BILLS, DB_PATH
    from src.schema import Answer, Article
    from src.db import State
    from src.llm import ollama_complete, build_article_prompt
    from src.utils_logging import get_logger
    from src import congress_api as capi

import httpx
log = get_logger("article_worker")

c_conf = {"security.protocol": "PLAINTEXT", 
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "article-workers",
    "auto.offset.reset": "earliest",
}

async def article_metadata(client: httpx.AsyncClient, bill_id: str):
    # Fill bill_title, sponsor_bioguide_id, bill_committee_ids
    overview = await capi.fetch_bill_overview(client, bill_id)
    committees = await capi.fetch_committees(client, bill_id)
    title = capi.extract_bill_title(overview)
    sponsor = capi.extract_sponsor(overview)
    sponsor_id = sponsor.get("bioguideId")
    committee_ids = []
    for c in committees.get("committees", []):
        code = c.get("code") or c.get("committeeCode")
        if code:
            committee_ids.append(code)
    return title, sponsor_id, committee_ids

# async def write_output(state: State):
#     articles = []
#     async with httpx.AsyncClient(timeout=30) as client:
#         for bill in BILLS:
#             qa = state.load_bill_answers(bill)
#             if len(qa) < 7:
#                 continue
#             qa_sections = {q: qa[q].content_md for q in qa}
#             prompt = build_article_prompt(bill, qa_sections)
#             content = await ollama_complete(prompt)
#             title, sponsor_id, committee_ids = await article_metadata(client, bill)
#             art = Article(
#                 bill_id=bill,
#                 bill_title=title,
#                 sponsor_bioguide_id=sponsor_id,
#                 bill_committee_ids=committee_ids,
#                 article_content=content
#             )
#             articles.append(art.model_dump())
#     with open(OUTPUT_PATH, "wb") as f:
#         f.write(orjson.dumps(articles, option=orjson.OPT_INDENT_2))
#     log.info(f"Wrote {len(articles)} articles to {OUTPUT_PATH}")
_last_written = 0
async def write_output(state: State):
    global _last_written
    articles = []
    async with httpx.AsyncClient(timeout=30) as client:
        for bill in BILLS:
            qa = state.load_bill_answers(bill)
            if len(qa) < 7:
                continue
            qa_sections = {q: qa[q].content_md for q in qa}
            prompt = build_article_prompt(bill, qa_sections)
            content = await ollama_complete(prompt)
            title, sponsor_id, committee_ids = await article_metadata(client, bill)
            art = Article(
                bill_id=bill,
                bill_title=title,
                sponsor_bioguide_id=sponsor_id,
                bill_committee_ids=committee_ids,
                article_content=content
            )
            articles.append(art.model_dump())

    if len(articles) != _last_written:  # only write when something changed
        with open(OUTPUT_PATH, "wb") as f:
            f.write(orjson.dumps(articles, option=orjson.OPT_INDENT_2))
        _last_written = len(articles)
        log.info("Wrote %d articles to %s", len(articles), OUTPUT_PATH)
    else:
        log.info("No change: %d articles ready; skipping write", _last_written)

async def run():
    state = State(DB_PATH)
    consumer = Consumer(c_conf)
    consumer.subscribe([ANSWER_TOPIC])
    log.info("Article worker started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                await write_output(state)
                continue
            if msg.error():
                log.error(msg.error())
                continue
            ans = Answer.model_validate_json(msg.value())
            state.upsert_answer(ans)
            consumer.commit(msg, asynchronous=False)
            log.info("Saved answer bill=%s q=%s", ans.bill_id, ans.question_id)
    finally:
        consumer.close()

if __name__ == "__main__":
    asyncio.run(run())
