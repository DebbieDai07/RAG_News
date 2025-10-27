# RAG News Generation Challenge – Reference Implementation
Debbie Dai

This repository builds a Kafka-compatible (Redpanda) distributed pipeline that fetches structured data from Congress.gov and generates Markdown news briefs for 10 target bills using a local LLM via Ollama.

## Stack

-   Python 3.11
-   Redpanda (Kafka-compatible) via Docker
-   SQLite for state tracking
-   Ollama (default model: `mistral`)

## Issue Encountering

The current blocker is that the question worker runs but doesn’t produce any output — no messages appear in the bill_answers topic, the answers table in state.db remains empty, and articles.json is not updated.

### Root Cause

-   The worker connects to Redpanda but fails to process tasks due to missing or invalid environment variables (e.g., CONGRESS_API_KEY or other API dependencies).
-   Earlier test containers (rag-news-app-run-\*) also left stale consumer sessions, which caused the Kafka group to show multiple members and prevented new workers from consuming tasks properly.

### Current State

-   Redpanda broker and topics (bill_tasks, bill_answers, bill_articles) are healthy.
-   Task publishing works (src.controller pushes tasks successfully).
-   The issue is isolated to the question worker’s processing and message production step.

## Quick Start

1.  Install [Ollama](https://ollama.com) and pull a model:

    ``` bash
    ollama pull mistral
    ollama serve
    ```

2.  Create `.env` (optional if API key required by your Congress.gov endpoint):

    ``` env
    CONGRESS_API_KEY=your_key
    ```

3.  Start Redpanda and the app (in separate terminals for each worker/process):

    ``` bash
    docker compose up -d redpanda
    docker compose build app

    # Publish tasks
    docker compose run --rm app python -m src.controller

    # Start workers
    docker compose run --rm app python -m src.workers.question_worker
    docker compose run --rm app python -m src.workers.linkcheck_worker
    docker compose run --rm app python -m src.workers.article_worker
    ```

4.  Check output:

    ``` bash
    cat output/articles.json
    ```

## Testing

``` bash
pytest -q
```

## Benchmark

``` bash
python scripts/benchmark.py
```

## Design

-   Controller publishes (bill, question) tasks to `bill_tasks`.
-   Question workers fetch and summarize, emitting to `bill_answers`.
-   Link-check worker validates links.
-   Article worker aggregates 7 answers per bill and generates a Markdown article, writing `output/articles.json`.

## Validate output

After the article worker runs, validate schema:

``` bash
docker compose run --rm app python scripts/validate_output.py output/articles.json
```

## Architecture (high level)

``` mermaid
flowchart LR
  C[Controller] -->|bill,question tasks| K((Kafka/Redpanda))
  subgraph Workers
    QW[Question Worker] -->|answers| K
    LC[Link-Check Worker] -->|validated answers| K
    AW[Article Worker] -->|articles.json| OUT[Output]
  end
  DB[(SQLite State)]
  QW <---> DB
  LC <---> DB
  AW <---> DB
```
