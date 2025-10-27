from __future__ import annotations
from pydantic import BaseModel, Field
from typing import Any, Dict, List, Optional

class Task(BaseModel):
    bill_id: str
    question_id: int
    task_type: str = Field(default="summarization")
    payload: Dict[str, Any] = Field(default_factory=dict)

class Answer(BaseModel):
    bill_id: str
    question_id: int
    content_md: str
    citations: List[str] = []
    links: List[str] = []

class Article(BaseModel):
    bill_id: str
    bill_title: Optional[str] = None
    sponsor_bioguide_id: Optional[str] = None
    bill_committee_ids: List[str] = []
    article_content: str

class Aggregated(BaseModel):
    bill_id: str
    answers: Dict[int, Answer]
