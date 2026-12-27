# Web Content Generator and Analyzer

An AI REST API and web app built with **FastAPI**, **Server-Sent Events (SSE)**, **SQLAlchemy**, and **OpenRouter** (`nvidia/nemotron-3.5-super-vl:free` and `perplexity/pplx-decider-flash-v1.3:free` via `TypeSafeClient`) that generates detailed articles from a user-given topic and analyzes their readability and sentiment.

> **Repository:** [mahendra0120/web-content-generator-and-analyzer](https://github.com/mahendra0120/Web-content-generator-and-analyzer)

## Features

* **Hybrid background generation & analysis** — Runs content generation and scoring inside FastAPI background workers (concurrency capped at 5 via `threading.Semaphore(5)`) so jobs finish and persist even if the client disconnects.

* **Real-time SSE updates** — Uses FastAPI's built-in `EventSourceResponse` and `ServerSentEvent` (`fastapi.sse`) with a thread-safe in-memory `PubSubHub` (`threading.Lock` + `asyncio.Queue` via `loop.call_soon_threadsafe`) to stream `status`, `delta`, `progress`, `complete`, and `error` events—no Redis required.

* **Persistent storage & polling fallback** — Stores search terms, generated articles, and analysis jobs in SQLAlchemy (`PostgreSQL` or `SQLite`) with per-row UTC timestamps (`utcnow`). Reconnecting clients immediately receive the saved DB snapshot, and `GET /generate/{request_id}` / `GET /analyse/{request_id}` act as automatic polling fallbacks.

* **Cached reuse for repeated search terms** — Reuses completed non-empty articles and their latest linked readability/sentiment analysis directly from the database without calling external APIs. In-flight jobs (`pending` / `processing`) attach to the existing stream, while `failed`, `cancelled`, or empty attempts trigger fresh generation.

* **Bootstrap web UI** — Single-page interface (`index2.html`) with live status indicators, **Import Generated Content** button, automatic `EventSource` streaming, polling fallback on disconnect, and automatic display of cached analysis (`Loaded from DB`).

* **Exponential backoff & retries** — Wraps both OpenRouter streaming and `TypeSafeClient` calls in `_run_with_backoff()` (up to 4 attempts with exponential backoff, jitter, and `Retry-After` handling for `429`, `5xx`, timeouts, and connection errors), resetting the token buffer on retry so text is never duplicated.

## Project Structure

```text
web-content-generator-and-analyzer/
├── gen_analyse_app/
│   ├── templates/
│   │   └── index2.html          # Bootstrap UI with EventSource SSE & polling fallback
│   ├── crud.py                  # SQLAlchemy helpers for terms, jobs, and cache lookups
│   ├── database.py              # SQLAlchemy engine, SessionLocal, Base (psycopg / SQLite)
│   ├── main.py                  # FastAPI app, routes, SSE endpoints, GET fallbacks
│   ├── models.py                # SQLAlchemy ORM models with job tracking columns
│   ├── pubsub.py                # Thread-safe in-memory PubSubHub (asyncio.Queue)
│   ├── schemas.py               # Pydantic request/response schemas & scoring TypedDicts
│   └── utility.py               # Background workers, OpenRouter streaming, TypeSafeClient, backoff
├── src/
│   └── web-content-generator-and-analyzer/__init__.py
├── .gitignore
├── .python-version              # Python 3.13
├── README.md
├── pyproject.toml               # Project metadata & dependencies
└── uv.lock
```

## Requirements

* **Python** `>= 3.13`

* [uv](https://www.google.com/search?q=https%3A%2F%2Fdocs.astral.sh%2Fuv%2F) (recommended) or `pip`

* A **PostgreSQL** or **SQLite** database URL

* An **OpenRouter** API key, OpenRouter base URL, and `TypeSafeClient` base URL

### Key Dependencies (`pyproject.toml`)

| Package | Version Constraint |
| ----- | ----- |
| `asyncio` | `>=4.0.0` |
| `dotenv` | `>=0.9.9` |
| `fastapi` | `>=0.168.3` |
| `jinja2` | `>=3.1.6` |
| `openai` | `>=3.74.1` |
| `psycopg` | `>=3.3.10` |
| `pydantic` | `>=2.14.4` |
| `requests` | `>=2.34.2` |
| `sqlalchemy` | `>=2.1.10` |
| `starlette` | `>=1.11.2` |
| `textstat` | `>=0.7.13` |
| `typesafe-sdk` | `>=0.7.6` |
| `typing` | `>=3.10.0.0` |
| `uvicorn` | `>=0.58.0` |

## Setup & Installation

1. **Clone the repository**

   ```bash
   git clone https://github.com/mahendra0120/web-content-generator-and-analyzer.git
   cd web-content-generator-and-analyzer
   ```

2. **Install dependencies**

   Using `uv`:

   ```bash
   uv sync
   ```

   Or with `pip` inside a Python 3.13+ virtual environment:

   ```bash
   pip install .
   ```

3. **Configure environment variables**

   Create a `.env` file in the project root (or inside `gen_analyse_app/`). The application reads these exact variable names via `load_dotenv(override=True)`:

   ```env
   DATABASE_URL=postgresql://postgres:password@localhost:5432/content_app
   # Or for local testing with SQLite:
   # DATABASE_URL=sqlite:///./app.db

   openrouter_api=your_api_key_here
   openrouter_base=https://openrouter.ai/api/v1
   openrouter_base(D)=https://openrouter.ai/api/ (if using typesafe_sdk) or https://openrouter.ai/api/v1/decisions (if using request module)
   ```

   > **Note:** Do not leave `DATABASE_URL` unset—`create_engine(None)` will fail at startup. If upgrading from an older database schema without job-tracking columns, drop/recreate (or migrate) `generated_content` and `sentiment_analysis`, as `Base.metadata.create_all(bind=engine)` does not alter existing tables.

## Running the App

Because `gen_analyse_app/main.py` and `gen_analyse_app/utility.py` use bare local imports (`import crud`, `from database import ...`, `from pubsub import hub`) and a relative template path (`Jinja2Templates(directory="templates")`), **start Uvicorn from inside the `gen_analyse_app/` directory** using a **single worker process** (so all 5 threads share the in-memory `pubsub.py` hub):

```bash
cd gen_analyse_app
uv run uvicorn main:app --reload
```

Or if using a standard activated virtual environment:

```bash
cd gen_analyse_app
uvicorn main:app --reload
```

Once running, open:

```text
http://127.0.0.1:8000/
```

## API Endpoints

| Method | Path | Description |
| ----- | ----- | ----- |
| `GET` | `/` | Renders the web interface (`index2.html`). |
| `POST` | `/generate/` | Returns `202` with `request_id` and `status`. Reuses completed/in-flight jobs for the same normalized topic; starts a new background worker otherwise. |
| `GET` | `/generate/{request_id}/stream` | Server-Sent Events (`EventSourceResponse`) stream of live generation updates and cached analysis on completion. |
| `GET` | `/generate/{request_id}` | JSON polling fallback returning `request_id`, `status`, `topic`, `generated_text`, `error`, and linked cached `analysis` (if present). |
| `POST` | `/analyse/` | Accepts `content` and optional `topic`. Links analysis to `topic` when provided and reuses completed results for matching topic + exact text. |
| `GET` | `/analyse/{request_id}/stream` | Server-Sent Events (`EventSourceResponse`) stream of live readability and sentiment progress. |
| `GET` | `/analyse/{request_id}` | JSON polling fallback returning `request_id`, `status`, `readability`, `sentiment`, and `error`. |

### `POST /generate/` Example

Request:

```bash
curl -X POST http://127.0.0.1:8000/generate/ \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "Quantum Computing"
  }'
```

Response (`202 Accepted`):

```json
{
  "request_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "pending"
}
```

*(If a completed article already exists for that topic, `status` is `"completed"` and the stream immediately replays the saved text and cached `analysis`.)*

### `POST /analyse/` Example

Request:

```bash
curl -X POST http://127.0.0.1:8000/analyse/ \
  -H "Content-Type: application/json" \
  -d '{
    "content": "Quantum computing uses qubits to perform calculations...",
    "topic": "Quantum Computing"
  }'
```

Response (`202 Accepted`):

```json
{
  "request_id": "9f8c2a10-4b3e-4d1a-8f2c-123456789abc",
  "status": "pending"
}
```

### SSE Events

**Generate stream (`/generate/{request_id}/stream`):**

* `status` — Current job status update (`pending`, `processing`, `completed`, or `failed`)

* `delta` — Streamed token chunk and cumulative `generated_text` from the model

* `complete` — Final snapshot including `generated_text` and any linked cached `analysis`

* `error` — Job failure snapshot with `error` details

**Analyse stream (`/analyse/{request_id}/stream`):**

* `progress` — Intermediate status update (emits `readability` as soon as it finishes)

* `complete` — Final `readability` and `sentiment` labels (`.choice` from `perplexity/pplx-decider-flash-v1.3:free`)

* `error` — Job failure snapshot with `error` details