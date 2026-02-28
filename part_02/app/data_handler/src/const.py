from typing import Final

HEADERS: Final[dict[str, str]] = {"Content-Type": "application/json"}

AVAILABLE_URLS: Final[list[str]] = [
    "/electronics",
    "/clothing",
    "/home-garden",
    "/automotive-tools",
    "/groceries",
    "/books",
    "/furniture",
    "/jewelry",
    "/watches",
    "/shoes",
    "/gardening",
    "/music-instruments",
    "/computers",
    "/software",
    "/clearance",
]

MIN_USER_ID: Final[int] = 1
MAX_USER_ID: Final[int] = 1000
MIN_SESSION_ID: Final[int] = 1000
MAX_SESSION_ID: Final[int] = 9999
