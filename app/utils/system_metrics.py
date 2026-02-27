"""System-level metrics helpers."""

from __future__ import annotations

import resource


def rss_memory_bytes() -> int:
    """Return resident set size in bytes for current process."""

    usage = resource.getrusage(resource.RUSAGE_SELF)
    # macOS reports bytes, Linux reports KiB.
    value = int(usage.ru_maxrss)
    if value < 10_000_000:
        return value * 1024
    return value
