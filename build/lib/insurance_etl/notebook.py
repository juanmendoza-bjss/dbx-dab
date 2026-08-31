from __future__ import annotations

from collections.abc import Iterable
from typing import Any


def read_widgets(dbutils: Any, names: Iterable[str]) -> dict[str, str]:
    """Read an explicit widget list so missing deployment parameters fail clearly."""
    return {name: dbutils.widgets.get(name) for name in names}
