from __future__ import annotations
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TASK_TOPIC = os.getenv("TASK_TOPIC", "bill_tasks")
ANSWER_TOPIC = os.getenv("ANSWER_TOPIC", "bill_answers")
ARTICLE_TOPIC = os.getenv("ARTICLE_TOPIC", "bill_articles")

DB_PATH = os.getenv("DB_PATH", "./state.db")
OUTPUT_PATH = os.getenv("OUTPUT_PATH", "./output/articles.json")

OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://localhost:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "mistral")

CONGRESS_API_KEY = os.getenv("CONGRESS_API_KEY")

BILLS = [
    "H.R.1", "H.R.5371", "H.R.5401", "H.R.1968",
    "H.Res.353", "S.24", "S.499", "S.2296", "S.2882", "S.Res.412"
]

REQUIRED_QUESTIONS = [1, 2, 3, 4, 5, 6, 7]
