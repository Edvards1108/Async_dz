"""Общие вспомогательные функции проекта."""

from __future__ import annotations

import logging


def setup_logging(level: int = logging.INFO) -> None:
    """Настроить базовое логирование для всего проекта."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%H:%M:%S",
    )
