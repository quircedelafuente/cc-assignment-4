"""The AI step: classify a support ticket and summarise it with an Azure AI Foundry
(Azure OpenAI) chat deployment.

What makes this different from calling the database:
- Rate limits: the deployment has a tokens-per-minute quota. Over it, the service answers
  429 with a Retry-After header. We wait exactly that long (plus jitter) and try again.
- Latency: a call takes ~1 s, against ~10 ms for a Cosmos point read. So the AI step never
  runs on a request path: the query API only reads what the worker already stored.
- Failure: timeouts, 5xx and malformed model output are retried with exponential backoff.
  When the attempts run out we raise AIUnavailable, and the caller stores the ticket
  *without* enrichment (status "pending") instead of losing it or blocking the pipeline.
"""
import json
import logging
import random
import time

import httpx
from azure.identity import DefaultAzureCredential, get_bearer_token_provider
from openai import (APIConnectionError, APIStatusError, APITimeoutError, AzureOpenAI,
                    BadRequestError, RateLimitError)

from . import config

log = logging.getLogger("ai")

CATEGORIES = ["billing", "technical", "account", "shipping", "other"]
SENTIMENTS = ["negative", "neutral", "positive"]
PRIORITIES = ["low", "medium", "high"]

SYSTEM = (
    "You triage customer-support tickets. Reply with one JSON object and nothing else, "
    'with exactly these keys: "category" (one of ' + ", ".join(CATEGORIES) + '), '
    '"sentiment" (one of ' + ", ".join(SENTIMENTS) + '), '
    '"priority" (one of ' + ", ".join(PRIORITIES) + '), '
    '"summary" (one sentence, at most 25 words).'
)


class AIUnavailable(Exception):
    """The enrichment could not be obtained within the retry budget."""


_client = None


def client() -> AzureOpenAI:
    global _client
    if _client is None:
        token_provider = get_bearer_token_provider(
            DefaultAzureCredential(), "https://cognitiveservices.azure.com/.default")
        # max_retries=0: the SDK's own retries would hide the 429s we want to see and log.
        _client = AzureOpenAI(azure_endpoint=config.OPENAI_ENDPOINT,
                              azure_ad_token_provider=token_provider,
                              api_version=config.OPENAI_API_VERSION,
                              timeout=httpx.Timeout(config.AI_TIMEOUT, connect=5.0),
                              max_retries=0)
    return _client


def _retry_after(err: APIStatusError) -> float | None:
    headers = err.response.headers if err.response is not None else {}
    for name, scale in (("retry-after-ms", 0.001), ("retry-after", 1.0)):
        value = headers.get(name)
        if value:
            try:
                return float(value) * scale
            except ValueError:
                pass
    return None


def _validate(raw: str | None) -> dict:
    if not isinstance(raw, str) or not raw.strip():
        # A reasoning model that spends its whole completion budget on reasoning, or a
        # filtered reply, comes back with no content at all.
        raise ValueError("model returned no content")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError(f"model output is not a JSON object: {raw[:200]}")
    out = {
        "category": str(data["category"]).lower(),
        "sentiment": str(data["sentiment"]).lower(),
        "priority": str(data["priority"]).lower(),
        "summary": str(data["summary"]).strip(),
    }
    if out["category"] not in CATEGORIES:
        out["category"] = "other"
    if out["sentiment"] not in SENTIMENTS or out["priority"] not in PRIORITIES or not out["summary"]:
        raise ValueError(f"model output outside the schema: {raw[:200]}")
    return out


def _next(attempt: int, wait: float, why: str = "") -> str:
    """Log suffix: the wait before the next attempt, or that this was the last one."""
    if attempt < config.AI_MAX_ATTEMPTS:
        return f", retrying in {wait:.1f}s{why}"
    return ", giving up for this pass"


def enrich(subject: str, body: str) -> dict:
    """Return {category, sentiment, priority, summary, model, latencyMs, attempts, tokens}."""
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": f"Subject: {subject}\n\n{body[:4000]}"}]
    last_error = None
    for attempt in range(1, config.AI_MAX_ATTEMPTS + 1):
        started = time.monotonic()
        try:
            # gpt-5.4-mini is a reasoning model: no temperature, and the completion budget
            # covers the hidden reasoning tokens too, so it is larger than the answer needs.
            resp = client().chat.completions.create(
                model=config.OPENAI_DEPLOYMENT, messages=messages,
                reasoning_effort=config.AI_REASONING_EFFORT,
                max_completion_tokens=config.AI_MAX_COMPLETION_TOKENS,
                response_format={"type": "json_object"})
            result = _validate(resp.choices[0].message.content)
            result.update(model=resp.model, attempts=attempt,
                          latencyMs=round((time.monotonic() - started) * 1000),
                          tokens=resp.usage.total_tokens if resp.usage else None)
            return result
        except RateLimitError as err:
            wait = _retry_after(err) or 2 ** attempt
            wait += random.uniform(0, 1)
            log.warning("429 rate limited (attempt %d/%d)%s", attempt, config.AI_MAX_ATTEMPTS,
                        _next(attempt, wait, " as Retry-After says"))
            last_error = "429 rate limited"
        except BadRequestError as err:
            # A 400 (content filter, prompt too long) will fail the same way every time.
            raise AIUnavailable(f"400 not retryable: {err.message}") from err
        except (APITimeoutError, APIConnectionError) as err:
            wait = 2 ** attempt + random.uniform(0, 1)
            log.warning("AI call failed: %s (attempt %d/%d)%s", type(err).__name__, attempt,
                        config.AI_MAX_ATTEMPTS, _next(attempt, wait))
            last_error = type(err).__name__
        except APIStatusError as err:
            if err.status_code < 500:
                raise AIUnavailable(f"{err.status_code} not retryable: {err.message}") from err
            wait = 2 ** attempt + random.uniform(0, 1)
            log.warning("AI service %d (attempt %d/%d)%s", err.status_code, attempt,
                        config.AI_MAX_ATTEMPTS, _next(attempt, wait))
            last_error = f"{err.status_code} from service"
        except (ValueError, KeyError, TypeError, IndexError, AttributeError) as err:
            wait = 1.0
            log.warning("model output rejected: %s (attempt %d/%d)%s", err, attempt,
                        config.AI_MAX_ATTEMPTS, _next(attempt, wait))
            last_error = "malformed model output"
        if attempt < config.AI_MAX_ATTEMPTS:
            time.sleep(wait)
    raise AIUnavailable(f"gave up after {config.AI_MAX_ATTEMPTS} attempts: {last_error}")
