from __future__ import annotations
import httpx
import os

OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://localhost:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "mistral")

async def ollama_complete(prompt: str) -> str:
    async with httpx.AsyncClient(timeout=120) as client:
        r = await client.post(f"{OLLAMA_HOST}/api/generate", json={
            "model": OLLAMA_MODEL,
            "prompt": prompt,
            "stream": False
        })
        r.raise_for_status()
        data = r.json()
        return data.get("response", "")

ARTICLE_SYSTEM_STYLE = (
    "You are a careful news writer. ONLY use the provided context. "
    "Answer the seven required questions explicitly and concisely. "
    "Return Markdown with inline links as given."
)

def build_article_prompt(bill_id: str, qa_sections: dict[int, str]) -> str:
    ordered = "\n\n".join([f"Q{q}:\n{qa_sections[q]}" for q in sorted(qa_sections)])
    return f"""{ARTICLE_SYSTEM_STYLE}
Bill: {bill_id}
Context (answers):
{ordered}

Write a cohesive 6-10 paragraph news brief in Markdown that integrates all answers.
Include links already present in the answers. Avoid hallucinations.
"""
