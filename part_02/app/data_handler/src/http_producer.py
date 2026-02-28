import logging
import os
import random
import time
from typing import Final, TypedDict

import requests
from src.const import AVAILABLE_URLS, HEADERS, MAX_SESSION_ID, MAX_USER_ID, MIN_SESSION_ID, MIN_USER_ID

logging.basicConfig(level=logging.WARNING, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

HTTP_LISTENER_HOST: Final[str] = os.getenv("HTTP_LISTENER_HOST", "localhost")
HTTP_ENDPOINT = f"http://{HTTP_LISTENER_HOST}:8443/clicks"

AVAILABLE_BROWSERS: Final[list[str]] = ["chrome", "firefox", "safari", "edge"]
AVAILABLE_DEVICES: Final[list[str]] = ["mobile", "desktop", "tablet"]
REQUEST_TIMEOUT: Final[int] = 5


class ClickEvent(TypedDict):
    user_id: int
    page: str
    timestamp: int
    session_id: str
    device: str
    browser: str


def create_sample_event() -> ClickEvent:
    """Генерирует случайное событие клика пользователя."""
    return ClickEvent(
        user_id=random.randint(MIN_USER_ID, MAX_USER_ID),
        page=random.choice(AVAILABLE_URLS),
        timestamp=int(time.time()),
        session_id=f"sess_{random.randint(MIN_SESSION_ID, MAX_SESSION_ID)}",
        device=random.choice(AVAILABLE_DEVICES),
        browser=random.choice(AVAILABLE_BROWSERS),
    )


def send_event(event: ClickEvent) -> bool:
    try:
        response = requests.post(HTTP_ENDPOINT, json=event, headers=HEADERS, timeout=REQUEST_TIMEOUT)
        return response.status_code == 200
    except requests.exceptions.RequestException as e:
        logger.error("Error sending event: %s", e)
        return False


def generate_user_clicks() -> None:
    """Генерация и отправка событий кликов пользователей через HTTP."""
    logger.info("Starting HTTP Mock Producer")
    logger.info("Sending events to: %s", HTTP_ENDPOINT)
    logger.info("=" * 60)

    count = success_count = 0
    try:
        while True:
            event = create_sample_event()
            if send_event(event):
                success_count += 1
                logger.info("Event #%d sent: user_id=%s, page=%s", count + 1, event["user_id"], event["page"])
            else:
                logger.error("✗ Event #%d failed to send", count + 1)
            count += 1
            time.sleep(random.uniform(0.1, 1.0))
    except KeyboardInterrupt:
        logger.info("\n" + "=" * 60)
        logger.info(
            "Final stats: %d events sent, %d successful (%.1f%%)",
            count,
            success_count,
            (success_count / count) * 100 if count > 0 else 0,
        )
    except Exception as e:
        logger.error("Unexpected error: %s", e)
