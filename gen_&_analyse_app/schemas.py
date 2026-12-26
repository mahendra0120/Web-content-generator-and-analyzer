from typing import TypedDict
from pydantic import BaseModel


class GeneratePayload(BaseModel):
    topic: str


class AnalysePayload(BaseModel):
    content: str
    topic: str | None = None


class JobAcceptedResponse(BaseModel):
    request_id: str
    status: str


class AnalyseStatusResponse(BaseModel):
    request_id: str
    status: str
    readability: str | None = None
    sentiment: str | None = None
    error: str | None = None


class GenerateStatusResponse(BaseModel):
    request_id: str
    status: str
    topic: str | None = None
    generated_text: str = ""
    error: str | None = None
    analysis: AnalyseStatusResponse | None = None


class RDecisionScoring(TypedDict):
    score: float
    legends: dict[float, str]
    probabilities: dict[float, float]
    confidence: float


class SDecisionScoring(TypedDict):
    choice: str
    probabilities: dict[float, float]
    confidence: float
