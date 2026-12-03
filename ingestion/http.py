"""HTTP plumbing shared by the source clients: retries, backoff and rate limits."""

import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)


class BudgetExhaustedError(RuntimeError):
    """The source's request budget is used up for now. Cached files are kept; rerun later."""


@dataclass(frozen=True)
class Window:
    max_requests: int
    seconds: float


@dataclass
class RateLimiter:
    """Sliding-window limiter over one or more windows (e.g. per hour and per day).

    If `state_file` is set, request timestamps are saved there so the limit
    holds across separate runs. Tiingo's hourly and daily caps need this; a
    per-process limiter would let two back-to-back runs blow through them.
    """

    windows: list[Window]
    state_file: Path | None = None
    clock: Callable[[], float] = time.time
    sleep: Callable[[float], None] = time.sleep
    _history: list[float] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.state_file and self.state_file.exists():
            self._history = json.loads(self.state_file.read_text())

    def wait_seconds(self) -> float:
        now = self.clock()
        longest = max(w.seconds for w in self.windows)
        self._history = [t for t in self._history if now - t < longest]
        wait = 0.0
        for window in self.windows:
            recent = [t for t in self._history if now - t < window.seconds]
            if len(recent) >= window.max_requests:
                oldest_that_counts = recent[-window.max_requests]
                wait = max(wait, oldest_that_counts + window.seconds - now)
        return wait

    def acquire(self, max_wait: float = float("inf")) -> None:
        wait = self.wait_seconds()
        if wait > max_wait:
            raise BudgetExhaustedError(
                f"rate limit reached; next request allowed in {wait / 60:.0f} min"
            )
        if wait > 0:
            log.info("rate limit: sleeping %.1fs", wait)
            self.sleep(wait)
        self._history.append(self.clock())
        if self.state_file:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            self.state_file.write_text(json.dumps(self._history))


def make_session(user_agent: str, total_retries: int = 5) -> requests.Session:
    """Session that retries transient failures with exponential backoff.

    429 is retried too, and urllib3 honours the Retry-After header when the
    server sends one. Only GETs are retried, which is all the clients use.
    """
    retry = Retry(
        total=total_retries,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    session.headers["User-Agent"] = user_agent
    session.headers["Accept-Encoding"] = "gzip, deflate"
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session
