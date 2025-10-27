
from __future__ import annotations
import asyncio
from confluent_kafka import Consumer, Producer
import httpx

import os, json, sqlite3, logging
from src.config import KAFKA_BOOTSTRAP, TASK_TOPIC, ANSWER_TOPIC, DB_PATH

try:
    from ..config import KAFKA_BOOTSTRAP, TASK_TOPIC, ANSWER_TOPIC, DB_PATH
    from ..schema import Task, Answer
    from ..db import State
    from ..utils_logging import get_logger
    from .. import congress_api as capi
except Exception:  # pragma: no cover
    from src.config import KAFKA_BOOTSTRAP, TASK_TOPIC, ANSWER_TOPIC, DB_PATH
    from src.schema import Task, Answer
    from src.db import State
    from src.utils_logging import get_logger
    from src import congress_api as capi

log = get_logger("question_worker")

c_conf = {"security.protocol": "PLAINTEXT", 
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "question-workers",
    "auto.offset.reset": "earliest",
    "debug": "broker,protocol,topic",
}
p_conf = {"security.protocol": "PLAINTEXT", "bootstrap.servers": KAFKA_BOOTSTRAP}

def md_link(text: str, url: str | None) -> str:
    return f"[{text}]({url})" if url else text

async def handle_q1(client: httpx.AsyncClient, bill_id: str):
    bill = await capi.fetch_bill_overview(client, bill_id)
    actions = await capi.fetch_actions(client, bill_id)
    summaries = await capi.fetch_summaries(client, bill_id)
    c, t, n = capi.parse_bill_id(bill_id)
    summary_txt = ""
    try:
        items = summaries.get("summaries") or summaries.get("summary") or []
        if isinstance(items, list) and items:
            summary_txt = items[0].get("text", "") or items[0].get("description", "") or ""
    except Exception:
        pass
    status_txt = ""
    try:
        acts = actions.get("actions") or []
        if isinstance(acts, list) and acts:
            status_txt = acts[0].get("text", "") or acts[0].get("description", "") or ""
    except Exception:
        pass
    web = capi.bill_web_url(c, t, n)
    content = f"**What it does & status**  \n{summary_txt}\n\n**Latest action:** {status_txt}  \n{md_link('Bill page', web)}"
    return Answer(bill_id=bill_id, question_id=1, content_md=content, citations=[web], links=[web])

async def handle_q2(client: httpx.AsyncClient, bill_id: str):
    data = await capi.fetch_committees(client, bill_id)
    committees = data.get("committees") or []
    parts = []
    links = []
    for com in committees:
        name = com.get("name") or com.get("committeeName") or "Committee"
        code = com.get("code") or com.get("committeeCode")
        url = com.get("url") or (capi.committee_web_url(code) if code else None)
        parts.append(f"- {md_link(name, url)}")
        if url:
            links.append(url)
    content = "**Committees**\n" + ("\n".join(parts) if parts else "None listed.")
    return Answer(bill_id=bill_id, question_id=2, content_md=content, citations=[], links=links)

async def handle_q3(client: httpx.AsyncClient, bill_id: str):
    bill = await capi.fetch_bill_overview(client, bill_id)
    s = capi.extract_sponsor(bill)
    url = s.get("url") or (capi.member_web_url(s.get("bioguideId") or "") if s.get("bioguideId") else None)
    display = s.get("fullName") or "Sponsor"
    extra = f" ({s.get('party')}-{s.get('state')})" if s.get("party") and s.get("state") else ""
    content = f"**Sponsor**  \n{md_link(display, url)}{extra}"
    return Answer(bill_id=bill_id, question_id=3, content_md=content, citations=[], links=[url] if url else [])

async def handle_q4(client: httpx.AsyncClient, bill_id: str):
    cos = await capi.fetch_cosponsors(client, bill_id)
    coms = await capi.fetch_committees(client, bill_id)
    committee_codes = set()
    for c in coms.get("committees", []):
        code = c.get("code") or c.get("committeeCode")
        if code:
            committee_codes.add(code)
    parts, links = [], []
    cos_list = cos.get("cosponsors") or cos.get("cosponsor") or []
    for m in cos_list:
        name = m.get("fullName") or m.get("name") or "Member"
        bid = m.get("bioguideId") or m.get("bioguide_id") or ""
        url = m.get("url") or (capi.member_web_url(bid) if bid else None)
        on_committee = False
        member_coms = m.get("committees") or []
        if isinstance(member_coms, list):
            for svc in member_coms:
                if isinstance(svc, dict) and (svc.get("code") in committee_codes):
                    on_committee = True
                    break
        tag = " (on committee)" if on_committee else ""
        parts.append(f"- {md_link(name, url)}{tag}")
        if url:
            links.append(url)
    content = "**Cosponsors**\n" + ("\n".join(parts) if parts else "None listed.") + "\n\n*Note: committee overlap flagged when detected.*"
    return Answer(bill_id=bill_id, question_id=4, content_md=content, citations=[], links=links)

async def handle_q5(client: httpx.AsyncClient, bill_id: str):
    actions = await capi.fetch_actions(client, bill_id)
    hearings = []
    for a in actions.get("actions", []):
        text = (a.get("text") or "").lower()
        if "hearing" in text:
            hearings.append(a.get("text"))
    content = "**Hearings**\n" + ("\n".join(f"- {h}" for h in hearings) if hearings else "No hearings found in bill actions. (Query committee hearings if available.)")
    return Answer(bill_id=bill_id, question_id=5, content_md=content, citations=[], links=[])

async def handle_q6(client: httpx.AsyncClient, bill_id: str):
    c, t, n = capi.parse_bill_id(bill_id)
    listing = await capi.fetch_bill_amendments(client, bill_id)
    items = listing.get("amendments") or []
    parts, links = [], []
    for it in items[:10]:
        a_c = it.get("congress", c)
        a_t = (it.get("type") or it.get("amendmentType") or "").lower()
        a_n = it.get("number") or it.get("amendmentNumber") or it.get("amendmentNumberNumeric")
        try:
            a_n = int(a_n)
        except Exception:
            continue
        if not a_t or not a_n:
            continue
        detail = await capi.fetch_amendment_detail(client, a_c, a_t, a_n)
        latest = (detail.get("latestAction") or detail.get("latest_action") or {})
        la_text = latest.get("text") or ""
        purpose = detail.get("purpose") or ""
        sponsor = (detail.get("sponsor") or {})
        sp_name = sponsor.get("fullName") or sponsor.get("name") or "Sponsor"
        sp_id = sponsor.get("bioguideId") or sponsor.get("bioguide_id")
        sp_url = capi.member_web_url(sp_id) if sp_id else None
        api_url = detail.get("url")
        parts.append(f"- **{a_t.upper()} {a_n}** by {md_link(sp_name, sp_url)} — {purpose or 'No purpose text.'}  \n  Latest: {la_text}")
        if sp_url:
            links.append(sp_url)
        if api_url:
            links.append(api_url)
    content = "**Amendments**\n" + ("\n".join(parts) if parts else "No amendments listed.")
    return Answer(bill_id=bill_id, question_id=6, content_md=content, citations=[], links=links)

async def handle_q7(client: httpx.AsyncClient, bill_id: str):
    votes = await capi.fetch_votes(client, bill_id)
    items = votes.get("votes") or []
    parts = []
    for v in items[:5]:
        label = capi.partyline_label(v)
        when = v.get("date") or v.get("actionDate") or ""
        result = v.get("resultText") or v.get("result") or ""
        parts.append(f"- {when}: {result} — **{label}**")
    content = "**Votes**\n" + ("\n".join(parts) if parts else "No votes recorded.")
    return Answer(bill_id=bill_id, question_id=7, content_md=content, citations=[], links=[])

async def handle_task(state: State, task: Task):
    async with httpx.AsyncClient(timeout=30) as client:
        q = task.question_id
        bill = task.bill_id
        if q == 1:
            ans = await handle_q1(client, bill)
        elif q == 2:
            ans = await handle_q2(client, bill)
        elif q == 3:
            ans = await handle_q3(client, bill)
        elif q == 4:
            ans = await handle_q4(client, bill)
        elif q == 5:
            ans = await handle_q5(client, bill)
        elif q == 6:
            ans = await handle_q6(client, bill)
        elif q == 7:
            ans = await handle_q7(client, bill)
        else:
            ans = Answer(bill_id=bill, question_id=q, content_md="", citations=[], links=[])
    state.upsert_answer(ans)
    return ans

async def run():
    state = State(DB_PATH)
    consumer = Consumer(c_conf)
    producer = Producer(p_conf)
    consumer.subscribe([TASK_TOPIC])
    log.info("Question worker started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error(msg.error())
                continue
            task = Task.model_validate_json(msg.value())
            ans = await handle_task(state, task)
            producer.produce(ANSWER_TOPIC, key=ans.bill_id.encode(), value=ans.model_dump_json().encode())
    finally:
        consumer.close()

# if __name__ == "__main__":
#     asyncio.run(run())


# def open_db():
#     db_path = os.getenv("DB_PATH", DB_PATH or "/workspace/state.db")
#     con = sqlite3.connect(db_path, isolation_level=None)  # autocommit OFF; we’ll commit explicitly
#     cur = con.cursor()
#     cur.execute("""
#     CREATE TABLE IF NOT EXISTS answers (
#       bill_id TEXT NOT NULL,
#       question_id INTEGER NOT NULL,
#       answer TEXT NOT NULL,
#       source_urls TEXT,
#       created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
#       PRIMARY KEY (bill_id, question_id)
#     )
#     """)
#     con.commit()
#     return con

def open_db():
    raw = os.getenv("DB_PATH") or DB_PATH or "/workspace/state.db"
    db_path = raw
    if not os.path.isabs(db_path):
        db_path = os.path.join("/workspace", db_path.lstrip("./"))
    log.info(f"Opening SQLite DB at {db_path}")
    con = sqlite3.connect(db_path, isolation_level=None)
    cur = con.cursor()
    cur.execute("""
    CREATE TABLE IF NOT EXISTS answers (
        bill_id TEXT NOT NULL,
        question_id INTEGER NOT NULL,
        answer TEXT NOT NULL,
        source_urls TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (bill_id, question_id)
    )
    """)
    con.commit()
    return con

def main():
    # Kafka IO
    c_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "question-workers",
        "auto.offset.reset": "earliest",
        "security.protocol": "PLAINTEXT",
    }
    p_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "security.protocol": "PLAINTEXT",
    }
    consumer = Consumer(c_conf)
    producer = Producer(p_conf)
    consumer.subscribe([TASK_TOPIC])

    # DB
    con = open_db()
    cur = con.cursor()

    log.info("Question worker started.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error("Kafka error: %s", msg.error())
                continue

            try:
                task = json.loads(msg.value())
            except Exception as e:
                log.exception("Bad task payload: %s", e)
                consumer.commit(msg, asynchronous=False)
                continue

            bill_id = task.get("bill_id")
            qid     = int(task.get("question_id", 0))

            answer_text = task.get("answer") or "ok"
            source_urls = json.dumps(task.get("sources", []))


            try:
                cur.execute("""
                    INSERT INTO answers (bill_id, question_id, answer, source_urls)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(bill_id, question_id) DO UPDATE SET
                        answer=excluded.answer,
                        source_urls=excluded.source_urls,
                        created_at=CURRENT_TIMESTAMP
                """, (bill_id, qid, answer_text, source_urls))
                con.commit()
            except Exception as e:
                log.exception("DB write failed for %s q%s", bill_id, qid)
                # do not commit Kafka offset if DB failed
                continue

            # Also publish to bill_answers
            try:
                out = {"bill_id": bill_id, "question_id": qid, "answer": answer_text}
                producer.produce(ANSWER_TOPIC, json.dumps(out).encode("utf-8"))
                producer.poll(0)
            except Exception:
                log.exception("Produce to %s failed", ANSWER_TOPIC)

            # Commit Kafka offset after DB write
            consumer.commit(msg, asynchronous=False)
            log.info("Processed %s q%s", bill_id, qid)

    finally:
        try:
            consumer.close()
        finally:
            con.close()

if __name__ == "__main__":
    main()