from abc import ABC
import logging
import re
import time
from datetime import datetime, timezone
from typing import Any, Iterable, List, Mapping, Optional, Tuple

import requests
from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import Stream
from airbyte_cdk.sources.streams.http import HttpStream

logger = logging.getLogger("airbyte")

ARCHIVE_BASE_URL = "https://arctic-shift.photon-reddit.com/"
REDDIT_WEB_URL = "https://www.reddit.com"
USER_AGENT = "status-bi-reddit-fetcher/3.0 (Airbyte source; mailto:bi@status.im)"
PAGE_LIMIT = 100
MIN_LOOKBACK_DAYS = 1
MAX_LOOKBACK_DAYS = 31
REQUEST_INTERVAL_SECONDS = 0.6


def _clean_subreddits(config: Mapping[str, Any]) -> List[str]:
    raw = config.get("subreddits") or []
    if isinstance(raw, str):
        raw = [raw]
    if not raw and config.get("subreddit"):
        raw = [config["subreddit"]]

    names: List[str] = []
    seen = set()
    for item in raw:
        name = str(item).strip()
        if name.lower().startswith("r/"):
            name = name[2:]
        name = name.strip().strip("/")
        if not name:
            continue
        key = name.casefold()
        if key in seen:
            continue
        seen.add(key)
        names.append(name)
    return names


def _clean_keywords(config: Mapping[str, Any]) -> List[str]:
    raw = config.get("keywords") or []
    if isinstance(raw, str):
        raw = [raw]
    keywords: List[str] = []
    seen = set()
    for item in raw:
        keyword = str(item).strip()
        if not keyword:
            continue
        key = keyword.casefold()
        if key in seen:
            continue
        seen.add(key)
        keywords.append(keyword)
    return keywords


def _clean_lookback_days(config: Mapping[str, Any]) -> int:
    raw = config.get("lookback_days", 1)
    try:
        days = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"lookback_days must be an integer, got {raw!r}") from exc
    if days < MIN_LOOKBACK_DAYS or days > MAX_LOOKBACK_DAYS:
        raise ValueError(
            f"lookback_days must be between {MIN_LOOKBACK_DAYS} and {MAX_LOOKBACK_DAYS}, got {days}"
        )
    return days


def _matches_keyword(keyword: str, title: str, text: str) -> bool:
    haystack = f"{title or ''}\n{text or ''}"
    if any(char.isspace() for char in keyword) or re.search(r"[^\w\s]", keyword, re.UNICODE):
        return keyword.casefold() in haystack.casefold()
    return re.search(rf"\b{re.escape(keyword)}\b", haystack, re.IGNORECASE) is not None


def _created(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    return datetime.fromtimestamp(float(value), tz=timezone.utc)


def _bare_id(value: Any) -> str:
    if not value:
        return ""
    return str(value).split("_", 1)[-1]


def _permalink(value: Any) -> str:
    permalink = value or ""
    if not permalink:
        return ""
    if permalink.startswith("http://") or permalink.startswith("https://"):
        return permalink
    if not permalink.startswith("/"):
        permalink = "/" + permalink
    return REDDIT_WEB_URL + permalink


def _rows(response: requests.Response) -> List[Mapping[str, Any]]:
    payload = response.json()
    data = payload.get("data")
    if not isinstance(data, list):
        message = payload.get("error") or str(payload)[:300]
        raise ValueError(f"Unexpected archive response: {message}")
    return data


def _post_record(data: Mapping[str, Any], subreddit: str) -> Mapping[str, Any]:
    return {
        "id": data.get("id"),
        "kind_tag": "t3",
        "kind_name": "link",
        "subreddit": subreddit,
        "post_url": _permalink(data.get("permalink")) or data.get("url") or "",
        "url": data.get("url") or "",
        "domain": data.get("domain") or "",
        "created_timestamp": _created(data.get("created_utc")),
        "timezone": "UTC",
        "title": data.get("title") or "",
        "text": data.get("selftext") or "",
        "html_text": "",
        "author": data.get("author") or "",
        "author_fullname": data.get("author_fullname") or "",
        "downs": data.get("downs", 0),
        "ups": data.get("ups", 0),
        "score": data.get("score", 0),
        "upvote_ratio": data.get("upvote_ratio"),
        "subreddit_subscribers": data.get("subreddit_subscribers"),
    }


class ArcticShiftStream(HttpStream, ABC):
    url_base = ARCHIVE_BASE_URL
    page_limit = PAGE_LIMIT
    primary_key = None

    def __init__(self, subreddits: List[str], lookback_days: int, **kwargs):
        super().__init__(**kwargs)
        self.subreddits = subreddits
        self.lookback_days = lookback_days
        self._last_request_time = None
        self._slice_key = None
        self._page_before = None

    def request_headers(
        self,
        stream_state: Mapping[str, Any] = None,
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Mapping[str, Any]:
        return {"User-Agent": USER_AGENT, "Accept": "application/json"}

    def request_kwargs(
        self,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Mapping[str, Any]:
        return {"timeout": 90}

    def should_retry(self, response: requests.Response) -> bool:
        # 422 is the archive's transient "query timed out" response.
        if response.status_code in (429, 422):
            return True
        return 500 <= response.status_code < 600

    def backoff_time(self, response: requests.Response) -> Optional[float]:
        if response.status_code == 429:
            raw = response.headers.get("X-RateLimit-Reset") or response.headers.get("Retry-After")
            try:
                return min(float(raw), 120.0) if raw else 15.0
            except ValueError:
                return 15.0
        if response.status_code == 422:
            logger.warning("Archive query timed out, retrying: %s", (response.text or "")[:180])
            return 8.0
        return None

    def _send(self, request: requests.PreparedRequest, request_kwargs: Mapping[str, Any]) -> requests.Response:
        if self._last_request_time is not None:
            elapsed = time.time() - self._last_request_time
            if elapsed < REQUEST_INTERVAL_SECONDS:
                time.sleep(REQUEST_INTERVAL_SECONDS - elapsed)
        self._last_request_time = time.time()
        return super()._send(request, request_kwargs)

    def stream_slices(
        self, *, sync_mode, cursor_field: List[str] = None, stream_state: Mapping[str, Any] = None
    ) -> Iterable[Optional[Mapping[str, Any]]]:
        for subreddit in self.subreddits:
            yield {"subreddit": subreddit}

    def _roll_slice(self, stream_slice: Optional[Mapping[str, Any]]) -> None:
        key = (stream_slice or {}).get("subreddit")
        if key != self._slice_key:
            self._slice_key = key
            self._page_before = None

    def path(
        self,
        *,
        stream_state: Mapping[str, Any] = None,
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> str:
        self._roll_slice(stream_slice)
        return self.endpoint

    def request_params(
        self,
        stream_state: Optional[Mapping[str, Any]],
        stream_slice: Optional[Mapping[str, Any]] = None,
        next_page_token: Optional[Mapping[str, Any]] = None,
    ):
        params = {
            "subreddit": stream_slice["subreddit"],
            "limit": self.page_limit,
            "sort": "desc",
            "after": f"{self.lookback_days}d",
        }
        if next_page_token:
            params.update(next_page_token)
        return params

    def next_page_token(self, response: requests.Response) -> Optional[Mapping[str, Any]]:
        rows = _rows(response)
        if len(rows) < self.page_limit:
            return None
        timestamps = [row["created_utc"] for row in rows if row.get("created_utc") is not None]
        if not timestamps:
            return None
        oldest = min(timestamps)
        if self._page_before is not None and oldest >= self._page_before:
            logger.warning("Stopping pagination for r/%s because the cursor did not move", self._slice_key)
            return None
        self._page_before = oldest
        # `before` is exclusive, so the boundary row is not repeated.
        return {"before": oldest}


class Subreddit(ArcticShiftStream):
    primary_key = "display_name"
    endpoint = "api/subreddits/search"

    def request_params(
        self,
        stream_state: Optional[Mapping[str, Any]],
        stream_slice: Optional[Mapping[str, Any]] = None,
        next_page_token: Optional[Mapping[str, Any]] = None,
    ):
        return {"subreddit": stream_slice["subreddit"], "limit": 1}

    def next_page_token(self, response: requests.Response) -> Optional[Mapping[str, Any]]:
        return None

    def parse_response(
        self,
        response: requests.Response,
        *,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Iterable[Mapping]:
        wanted = stream_slice["subreddit"].casefold()
        for row in _rows(response):
            display_name = str(row.get("display_name") or "")
            if display_name.casefold() != wanted:
                continue
            record = dict(row)
            record.pop("_meta", None)
            yield record
            return
        logger.warning("No subreddit record found for r/%s", stream_slice["subreddit"])


class Posts(ArcticShiftStream):
    primary_key = "id"
    cursor_field = "created_timestamp"
    endpoint = "api/posts/search"

    def parse_response(
        self,
        response: requests.Response,
        *,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Iterable[Mapping]:
        subreddit = stream_slice["subreddit"]
        for row in _rows(response):
            try:
                yield _post_record(row, subreddit)
            except Exception as exc:
                logger.warning("Failed to parse post %s from r/%s: %s", row.get("id"), subreddit, exc)


class SearchPosts(Posts):
    """Posts in the lookback window whose title or body matches a configured keyword."""

    primary_key = ["id", "keyword"]

    def __init__(self, keywords: List[str], **kwargs):
        super().__init__(**kwargs)
        self.keywords = keywords

    def read_records(
        self,
        sync_mode,
        cursor_field: List[str] = None,
        stream_slice: Mapping[str, Any] = None,
        stream_state: Mapping[str, Any] = None,
    ) -> Iterable[Mapping[str, Any]]:
        # An empty keyword list is a successful sync with zero rows. Yielding no
        # slices makes Airbyte mark the stream unavailable.
        if not self.keywords:
            return
        yield from super().read_records(
            sync_mode, cursor_field=cursor_field, stream_slice=stream_slice, stream_state=stream_state
        )

    def parse_response(
        self,
        response: requests.Response,
        *,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Iterable[Mapping]:
        for row in super().parse_response(
            response, stream_state=stream_state, stream_slice=stream_slice, next_page_token=next_page_token
        ):
            for keyword in self.keywords:
                if _matches_keyword(keyword, row.get("title") or "", row.get("text") or ""):
                    matched = dict(row)
                    matched["keyword"] = keyword
                    yield matched


class Comments(ArcticShiftStream):
    primary_key = "id"
    cursor_field = "created_timestamp"
    endpoint = "api/comments/search"

    def parse_response(
        self,
        response: requests.Response,
        *,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Iterable[Mapping]:
        subreddit = stream_slice["subreddit"]
        for row in _rows(response):
            try:
                comment_id = row.get("id") or ""
                post_id = _bare_id(row.get("link_id"))
                yield {
                    "id": f"{subreddit}-{post_id}-{comment_id}",
                    "post_id": f"{subreddit}-{post_id}",
                    "subreddit": subreddit,
                    "comment_id": comment_id,
                    "created_timestamp": _created(row.get("created_utc")),
                    "timezone": "UTC",
                    "parent_id": _bare_id(row.get("parent_id")),
                    "author": row.get("author") or "",
                    "text": row.get("body") or "",
                    "html_text": "",
                    "url": _permalink(row.get("permalink")),
                    "ups": row.get("ups") or 0,
                    "downs": row.get("downs") or 0,
                    "score": row.get("score") or 0,
                }
            except Exception as exc:
                logger.warning("Failed to parse comment %s from r/%s: %s", row.get("id"), subreddit, exc)


class SourceRedditFetcher(AbstractSource):
    def check_connection(self, logger: logging.Logger, config: Mapping[str, Any]) -> Tuple[bool, Any]:
        try:
            subreddits = _clean_subreddits(config)
            lookback_days = _clean_lookback_days(config)
        except ValueError as exc:
            return False, str(exc)
        if not subreddits:
            return False, "No subreddits specified in configuration"

        subreddit = subreddits[0]
        url = ARCHIVE_BASE_URL + "api/posts/search"
        logger.info("Checking Arctic Shift for r/%s, lookback %s day(s)", subreddit, lookback_days)
        try:
            response = _check_get(url, {"subreddit": subreddit, "limit": 1, "sort": "desc"})
        except requests.RequestException as exc:
            return False, f"Could not reach the Reddit archive: {exc}"
        if response.status_code != 200:
            detail = ""
            try:
                detail = response.json().get("error") or response.text[:200]
            except ValueError:
                detail = response.text[:200]
            return False, f"Reddit archive returned HTTP {response.status_code}: {detail}"
        logger.info(
            "Connected. Will read %s subreddit(s) from the archive: %s",
            len(subreddits),
            ", ".join(subreddits),
        )
        return True, None

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        subreddits = _clean_subreddits(config)
        lookback_days = _clean_lookback_days(config)
        keywords = _clean_keywords(config)
        if not subreddits:
            raise ValueError("No subreddits specified in configuration")

        args = {"subreddits": subreddits, "lookback_days": lookback_days}
        streams: List[Stream] = [
            Subreddit(**args),
            Posts(**args),
            Comments(**args),
            SearchPosts(keywords=keywords, **args),
        ]
        logger.info(
            "Reading r/%s for the last %s day(s). Keyword filters: %s",
            ", r/".join(subreddits),
            lookback_days,
            ", ".join(keywords) if keywords else "none",
        )
        return streams


def _check_get(url: str, params: Mapping[str, Any]) -> requests.Response:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    response = None
    for attempt in range(6):
        response = requests.get(url, params=params, headers=headers, timeout=60)
        if response.status_code == 429 and attempt < 5:
            raw = response.headers.get("X-RateLimit-Reset") or "10"
            try:
                time.sleep(min(float(raw), 120.0))
            except ValueError:
                time.sleep(10)
            continue
        if response.status_code == 422 and attempt < 5:
            time.sleep(8)
            continue
        return response
    return response
