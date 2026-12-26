from sqlalchemy.orm import Session
import models


def get_search_term(db: Session, term: str):
    return db.query(models.SearchTerm).filter(models.SearchTerm.term == term.strip().lower()).first()


def create_search_term(db: Session, term: str):
    db_search_term = models.SearchTerm(term=term.strip().lower())
    db.add(db_search_term)
    db.commit()
    db.refresh(db_search_term)
    return db_search_term


def if_search_term(db: Session, term: str):
    normalized = term.strip().lower()
    existing = get_search_term(db, normalized)
    if existing:
        return existing
    return create_search_term(db, normalized)


def create_job(db: Session, request_id: str, search_term_id: int):
    job = models.GeneratedContent(
        request_id=request_id,
        status="pending",
        content="",
        search_term_id=search_term_id
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    return job


def req_id_content(db: Session, request_id: str):
    return db.query(models.GeneratedContent).filter(models.GeneratedContent.request_id == request_id).first()


def reusable_content(db: Session, search_term_id: int):
    completed = (
        db.query(models.GeneratedContent)
        .filter(
            models.GeneratedContent.search_term_id == search_term_id,
            models.GeneratedContent.status == "completed"
        )
        .order_by(models.GeneratedContent.id.desc())
        .all()
    )
    for job in completed:
        if job.content and job.content.strip():
            return job

    in_flight = (
        db.query(models.GeneratedContent)
        .filter(
            models.GeneratedContent.search_term_id == search_term_id,
            models.GeneratedContent.status.in_(("pending", "processing"))
        )
        .order_by(models.GeneratedContent.id.desc())
        .first()
    )
    return in_flight


def fetch_old_analysis(db: Session, search_term_id: int):
    return (
        db.query(models.SentimentAnalysis)
        .filter(
            models.SentimentAnalysis.search_term_id == search_term_id,
            models.SentimentAnalysis.status == "completed",
            models.SentimentAnalysis.readability.isnot(None),
            models.SentimentAnalysis.sentiment.isnot(None)
        )
        .order_by(models.SentimentAnalysis.id.desc())
        .first()
    )


def update_job(
    db: Session,
    request_id: str,
    *,
    status: str | None = None,
    content: str | None = None,
    error: str | None = None
):
    job = req_id_content(db, request_id)
    if not job:
        return None
    if status is not None:
        job.status = status
    if content is not None:
        job.content = content
    if error is not None:
        job.error = error
    db.commit()
    db.refresh(job)
    return job


def create_sentiment(db: Session, request_id: str, search_term_id: int, input_content: str):
    job = models.SentimentAnalysis(
        request_id=request_id,
        status="pending",
        input_content=input_content,
        search_term_id=search_term_id
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    return job


def req_id_analysis(db: Session, request_id: str):
    return db.query(models.SentimentAnalysis).filter(models.SentimentAnalysis.request_id == request_id).first()


def update_sentiment(
    db: Session,
    request_id: str,
    *,
    status: str | None = None,
    readability: str | None = None,
    sentiment: str | None = None,
    error: str | None = None
):
    job = req_id_analysis(db, request_id)
    if not job:
        return None
    if status is not None:
        job.status = status
    if readability is not None:
        job.readability = readability
    if sentiment is not None:
        job.sentiment = sentiment
    if error is not None:
        job.error = error
    db.commit()
    db.refresh(job)
    return job
