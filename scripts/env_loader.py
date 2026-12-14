"""Minimal stdlib .env loader so scripts read configuration via os.getenv()."""

import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)


def load_env(env_path=".env"):
    target_path = Path(env_path)
    loaded = {}

    try:
        if not target_path.exists() and str(env_path) == ".env":
            candidates = [Path(__file__).resolve().parent.parent / ".env"]
            candidates.extend(parent / ".env" for parent in Path.cwd().resolve().parents)
            for candidate in candidates:
                if candidate.is_file():
                    target_path = candidate
                    if Path.cwd().resolve() != target_path.parent.resolve():
                        logger.info(
                            "Located %s from %s; switching working directory to %s",
                            target_path,
                            Path.cwd(),
                            target_path.parent,
                        )
                        os.chdir(target_path.parent)
                    break

        if target_path.exists():
            for raw_line in target_path.read_text(encoding="utf-8").splitlines():
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                if line.startswith("export "):
                    line = line[len("export "):].strip()
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                    value = value[1:-1]
                if key:
                    os.environ.setdefault(key, value)
                    loaded[key] = os.environ[key]
            logger.debug("Loaded %d environment keys from %s", len(loaded), target_path)
        else:
            logger.warning("Environment file not found: %s", target_path)
    except OSError as exc:
        logger.exception("Failed to read environment file %s: %s", target_path, exc)
        raise
    except Exception as exc:
        logger.exception("Unexpected error while loading environment config: %s", exc)
        raise

    return loaded


def get_required_env(var_name):
    value = os.getenv(var_name)
    if value is None or not str(value).strip():
        logger.error("Missing required .env variable: %s", var_name)
        raise ValueError(f"Missing required .env variable: {var_name}")
    return str(value).strip()
