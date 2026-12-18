import time
from typing import Callable, Iterable


RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class RetryableApiError(Exception):
    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


def build_codes_to_fetch(
    catalog_codes: Iterable[str],
    pending_failed_codes: Iterable[str],
) -> tuple[list[str], set[str]]:
    """Une códigos pendentes (prioridade) com o catálogo sem duplicar."""
    pending_set = {str(c).strip() for c in pending_failed_codes if c and str(c).strip()}
    ordered: list[str] = []
    seen: set[str] = set()

    for code in list(pending_failed_codes) + list(catalog_codes):
        normalized = str(code).strip()
        if normalized and normalized not in seen:
            seen.add(normalized)
            ordered.append(normalized)

    return ordered, pending_set


def fetch_page_with_retries(
    fetcher: Callable[[str, int], tuple[int, dict, float | None]],
    code: str,
    page: int,
    max_attempts: int = 5,
    base_backoff_s: float = 1.0,
    max_backoff_s: float = 30.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict:
    """
    fetcher(code, page) -> (status_code, payload, retry_after_seconds)
    Levanta RetryableApiError após esgotar tentativas em 429/5xx/timeout.
    """
    last_error = ""
    last_status: int | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            status_code, payload, retry_after = fetcher(code, page)
            last_status = status_code

            if 200 <= status_code < 300:
                return payload

            if status_code in RETRYABLE_STATUS_CODES:
                last_error = f"HTTP {status_code} on code={code} page={page}"
                if attempt == max_attempts:
                    raise RetryableApiError(last_error, status_code=status_code)
                wait_s = (
                    float(retry_after)
                    if retry_after is not None and retry_after > 0
                    else min(max_backoff_s, base_backoff_s * (2 ** (attempt - 1)))
                )
                sleep_fn(wait_s)
                continue

            raise RuntimeError(f"Non-retryable HTTP {status_code} on code={code} page={page}")

        except RetryableApiError:
            raise
        except TimeoutError as exc:
            last_error = f"Timeout on code={code} page={page}: {exc}"
            if attempt == max_attempts:
                raise RetryableApiError(last_error, status_code=last_status) from exc
            sleep_fn(min(max_backoff_s, base_backoff_s * (2 ** (attempt - 1))))
        except Exception as exc:
            last_error = f"Error on code={code} page={page}: {exc}"
            if attempt == max_attempts:
                raise RetryableApiError(last_error, status_code=last_status) from exc
            sleep_fn(min(max_backoff_s, base_backoff_s * (2 ** (attempt - 1))))

    raise RetryableApiError(last_error or "Unknown fetch error", status_code=last_status)
