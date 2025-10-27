from __future__ import annotations
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from pathlib import Path

from .schema import Answer

class State:
    def __init__(self, path: str | None = None):
        if path is None:
            path = "./state.db"
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.engine: Engine = create_engine(f"sqlite:///{path}", future=True)
        self._init()

    def _init(self):
        with self.engine.begin() as conn:
            conn.execute(text("""

                CREATE TABLE IF NOT EXISTS qa (

                  bill_id TEXT,

                  question_id INTEGER,

                  content_md TEXT,

                  citations TEXT,

                  links TEXT,

                  PRIMARY KEY (bill_id, question_id)

                )

            """))

    def upsert_answer(self, ans: Answer):
        with self.engine.begin() as conn:
            conn.execute(text("""

                INSERT INTO qa (bill_id, question_id, content_md, citations, links)

                VALUES (:b, :q, :c, :ci, :l)

                ON CONFLICT(bill_id, question_id) DO UPDATE SET

                  content_md=excluded.content_md,

                  citations=excluded.citations,

                  links=excluded.links

            """),
            dict(b=ans.bill_id, q=ans.question_id, c=ans.content_md,
                 ci=",".join(ans.citations), l=",".join(ans.links)))

    def load_bill_answers(self, bill_id: str) -> dict[int, Answer]:
        with self.engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT question_id, content_md, citations, links FROM qa WHERE bill_id=:b"
            ), dict(b=bill_id)).all()
        out = {}
        for q, c, ci, l in rows:
            out[q] = Answer(bill_id=bill_id, question_id=q, content_md=c,
                            citations=(ci.split(",") if ci else []),
                            links=(l.split(",") if l else []))
        return out
