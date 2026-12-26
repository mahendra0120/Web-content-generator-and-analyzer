import logging
import os
import random
import threading
import time
from collections.abc import Callable
from typing import TypeVar

import textstat
from dotenv import load_dotenv
from openai import APIConnectionError, APIStatusError, APITimeoutError, OpenAI, RateLimitError
from typesafe_sdk import Choice, TypeSafeClient

import crud
from database import SessionLocal
from pubsub import hub

load_dotenv(override=True)
logger = logging.getLogger(__name__)

or_key = os.getenv("openrouter_api")
or_base = os.getenv("openrouter_base")
or_dbase = os.getenv("so_openrouter_base(D)")

or_client = OpenAI(base_url=or_base, api_key=or_key, max_retries=0)

semaphore = threading.Semaphore(5)

DB_FLUSH_INTERVAL_S = 0.4
DB_FLUSH_CHAR_THRESHOLD = 250

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
T = TypeVar("T")


def re_extraction(exc: Exception) -> float | None:
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None) if response is not None else None
    if not headers:
        return None
    raw = headers.get("retry-after") or headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return max(0.0, float(raw))
    except (TypeError, ValueError):
        return None


def retry_error(exc: Exception) -> bool:
    if isinstance(exc, (RateLimitError, APITimeoutError, APIConnectionError)):
        return True
    if isinstance(exc, APIStatusError) and exc.status_code in RETRYABLE_STATUS_CODES:
        return True
    status_code = getattr(exc, "status_code", None)
    if status_code in RETRYABLE_STATUS_CODES:
        return True
    msg = str(exc).lower()
    return any(token in msg for token in ("429", "rate limit", "too many requests", "temporarily unavailable"))


def backoff_method(
    fn: Callable[[], T],
    *,
    label: str,
    max_attempts: int = 4,
    base_delay_s: float = 1.0,
    max_delay_s: float = 30.0
) -> T:
    for attempt in range(max_attempts):
        try:
            return fn()
        except Exception as exc:
            is_last_attempt = attempt == max_attempts - 1
            if is_last_attempt or not retry_error(exc):
                raise

            retry_after = re_extraction(exc)
            if retry_after is not None:
                delay = min(retry_after, max_delay_s)
            else:
                exp_delay = min(base_delay_s * (2 ** attempt), max_delay_s)
                delay = exp_delay + random.uniform(0.0, min(1.0, exp_delay * 0.25))

            logger.warning(
                "%s failed (%s); retrying in %.2fs (attempt %d/%d)",
                label,
                exc,
                delay,
                attempt + 1,
                max_attempts
            )
            time.sleep(delay)

    raise RuntimeError(f"{label} exhausted retries")


def content_generation(request_id: str, topic: str) -> None:
    db = SessionLocal()
    try:
        with semaphore:
            crud.update_job(db, request_id, status="processing")
            hub.publish(
                request_id,
                "status",
                {"request_id": request_id, "status": "processing", "topic": topic}
            )

            def stream_content() -> str:
                stream = or_client.chat.completions.create(
                    model="nvidia/nemotron-3.5-super-vl:free",
                    messages=[
                        {"role": "system", "content": "You are a helpful assistant"},
                        {"role": "user", "content": f"Write a detailed article about {topic}. Strip any Markdown tags."},
                    ],
                    stream=True
                )

                parts: list[str] = []
                chars_since_flush = 0
                last_flush = time.monotonic()

                for chunk in stream:
                    delta = chunk.choices[0].delta.content if chunk.choices else None
                    if not delta:
                        continue
                    parts.append(delta)
                    full_text = "".join(parts)
                    chars_since_flush += len(delta)

                    hub.publish(
                        request_id,
                        "delta",
                        {"request_id": request_id, "delta": delta, "generated_text": full_text}
                    )

                    now = time.monotonic()
                    if chars_since_flush >= DB_FLUSH_CHAR_THRESHOLD or (now - last_flush) >= DB_FLUSH_INTERVAL_S:
                        crud.update_job(db, request_id, content=full_text)
                        chars_since_flush = 0
                        last_flush = now

                return "".join(parts).strip()

            final_text = backoff_method(stream_content, label=f"generate[{request_id}]")
            crud.update_job(db, request_id, status="completed", content=final_text)
            hub.publish(
                request_id,
                "complete",
                {
                    "request_id": request_id,
                    "status": "completed",
                    "topic": topic,
                    "generated_text": final_text,
                    "error": None
                }
            )
    except Exception as exc:
        db.rollback()
        err = str(exc)
        crud.update_job(db, request_id, status="failed", error=err)
        hub.publish(
            request_id,
            "error",
            {
                "request_id": request_id,
                "status": "failed",
                "topic": topic,
                "generated_text": "",
                "error": err
            }
        )
    finally:
        db.close()


def content_analysis(request_id: str, content: str) -> None:
    db = SessionLocal()
    try:
        with semaphore:
            crud.update_sentiment(db, request_id, status="processing")
            hub.publish(
                request_id,
                "progress",
                {
                    "request_id": request_id,
                    "status": "processing",
                    "readability": None,
                    "sentiment": None,
                    "error": None
                }
            )

            readability = backoff_method(
                lambda: get_readability_score(content),
                label=f"readability[{request_id}]"
            )
            crud.update_sentiment(db, request_id, readability=readability)
            hub.publish(
                request_id,
                "progress",
                {
                    "request_id": request_id,
                    "status": "processing",
                    "readability": readability,
                    "sentiment": None,
                    "error": None
                }
            )

            sentiment = backoff_method(
                lambda: get_sentiment_analysis(content),
                label=f"sentiment[{request_id}]"
            )
            crud.update_sentiment(
                db,
                request_id,
                sentiment=sentiment,
                status="completed"
            )
            hub.publish(
                request_id,
                "complete",
                {
                    "request_id": request_id,
                    "status": "completed",
                    "readability": readability,
                    "sentiment": sentiment,
                    "error": None
                }
            )
    except Exception as exc:
        db.rollback()
        err = str(exc)
        crud.update_sentiment(db, request_id, status="failed", error=err)
        hub.publish(
            request_id,
            "error",
            {
                "request_id": request_id,
                "status": "failed",
                "readability": None,
                "sentiment": None,
                "error": err
            }
        )
    finally:
        db.close()


def get_readability_score(content: str) -> str:
    state = {
        "text": content,
        "readability_metrics": textstat.automated_readability_index(content),
        "scoring_metric": "Starting score from 1 would be graded with kindergarten level and higher the score, higher the standard."
    }
    with TypeSafeClient(api_key=or_key, base_url=or_dbase) as nemo:
        result = nemo.system_one(
            model="perplexity/pplx-decider-flash-v1.3:free",
            state=state,
            questions={
                "readability": Choice(
                    instructions="how readable is the content?",
                    criteria={
                        "0-20": "Unintelligible, contradictory, or gibberish.",
                        "20-40": "Hard to follow; vague wording, poor flow, or unexplained jargon.",
                        "40-60": "Understandable, but wordy, repetitive, or unevenly structured.",
                        "60-80": "Clear, logical, and well-structured with only minor friction.",
                        "80-100": "Exceptionally clear, direct, and effortless to scan."
                    }
                )
            }
        )
    return result.answers["readability"].choice


def get_sentiment_analysis(content: str) -> str:
    with TypeSafeClient(api_key=or_key, base_url=or_dbase) as nemo:
        result = nemo.system_one(
            model="perplexity/pplx-decider-flash-v1.3:free",
            state=content,
            questions={
                "sentiment": Choice(
                    instructions="What is the sentiment of the content?",
                    criteria={
                        "Positive": "The content describes good points about the topic; Supportive",
                        "Neutral": "Matter-of-fact, balanced, or no clear stance.; Unbiased",
                        "Negative": "The content describes bad points about the topic; Dismissive",
                        "Mixed": "The content describes both good and bad points about the topic; Nuanced"
                    }
                )
            }
        )
    return result.answers["sentiment"].choice
