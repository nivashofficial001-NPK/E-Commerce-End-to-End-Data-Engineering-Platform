"""Structured logging configuration (console + file log, no sensitive leaks)."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path

_SECRET_PATTERN = re.compile(
    r"(password|passwd|pwd|secret|token|api_key|fernet_key)(\s*[:=]\s*)([^\s,;'\"]+)",
    re.IGNORECASE,
)


def _redact(text: str) -> str:
    return _SECRET_PATTERN.sub(r"\1\2***REDACTED***", text)


class StructuredJsonFormatter(logging.Formatter):
    """Emit structured single-line JSON log entries for file logs."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": _redact(record.getMessage()),
        }
        if hasattr(record, "batch_id"):
            payload["batch_id"] = getattr(record, "batch_id")
        if record.exc_info:
            payload["exception"] = _redact(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False)


class RedactingTextFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return _redact(super().format(record))


def get_logger(name: str, log_dir: Path | None = None, level: str = "INFO") -> logging.Logger:
    """Create or retrieve a configured logger writing to console and optional JSON log file."""
    logger = logging.getLogger(name)
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    logger.setLevel(numeric_level)

    if not logger.handlers:
        console = logging.StreamHandler()
        console.setLevel(numeric_level)
        console.setFormatter(
            RedactingTextFormatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s", "%Y-%m-%d %H:%M:%S")
        )
        logger.addHandler(console)

        if log_dir is not None:
            log_dir.mkdir(parents=True, exist_ok=True)
            file_handler = logging.FileHandler(log_dir / "pipeline.jsonl", encoding="utf-8")
            file_handler.setLevel(numeric_level)
            file_handler.setFormatter(StructuredJsonFormatter())
            logger.addHandler(file_handler)

        logger.propagate = False
    return logger


def close_file_handlers(prefix: str = "etl.") -> None:
    """Close and detach file handlers on matching loggers (useful on Windows cleanup/tests)."""
    for name, obj in list(logging.Logger.manager.loggerDict.items()):
        if isinstance(obj, logging.Logger) and name.startswith(prefix):
            for handler in list(obj.handlers):
                if isinstance(handler, logging.FileHandler):
                    handler.close()
                    obj.removeHandler(handler)

