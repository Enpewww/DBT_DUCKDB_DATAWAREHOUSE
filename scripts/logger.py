"""Shared logging configuration driven by LOG_LEVEL from .env."""

import logging
import os

try:
    from scripts.env_loader import load_env
except ImportError:
    from env_loader import load_env

LOG_FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"

logger = logging.getLogger(__name__)


def setup_logging(level_name=None):
    root_logger = logging.getLogger()

    try:
        load_env()
        raw_level = level_name if level_name is not None else os.getenv("LOG_LEVEL")
        if raw_level is None or not str(raw_level).strip():
            raise ValueError("Missing required .env variable: LOG_LEVEL")

        level = getattr(logging, str(raw_level).strip().upper(), None)
        if not isinstance(level, int):
            raise ValueError(f"Invalid LOG_LEVEL value: {raw_level}")

        if not root_logger.handlers:
            logging.basicConfig(level=level, format=LOG_FORMAT)
        else:
            root_logger.setLevel(level)

        logger.debug("Logging configured at level %s", logging.getLevelName(level))
    except Exception as exc:
        logger.exception("Failed to configure logging: %s", exc)
        raise

    return root_logger
