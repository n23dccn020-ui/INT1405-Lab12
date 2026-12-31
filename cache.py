import math
import time
from dataclasses import dataclass

from protocol import Error


def ttl_value(value):
    seconds = float(value)
    if not math.isfinite(seconds) or seconds < 0:
        raise Error("INVALID_TTL")
    return seconds


@dataclass
class Entry:
    meta: dict
    data: bytes
    ttl: float
    checked: float
    dirty: bool = False
    opened: bool = True
    valid: bool = True

    def expired(self):
        return time.monotonic() - self.checked >= self.ttl

    def matches(self, meta):
        return self.valid and all(self.meta[k] == meta[k] for k in ("file_handle", "mtime", "version"))
