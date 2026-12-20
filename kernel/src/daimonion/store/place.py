"""Who is calling and from where: the names every part of the store shares.

None of these is ever taken from a model's free choice. The origin comes from
the connection. The ids are the kernel's own: a model may pass one back, and it
is honoured only inside a namespace the caller's token names.
"""

import uuid
from dataclasses import dataclass
from typing import NewType

ProjectId = NewType("ProjectId", uuid.UUID)
SessionId = NewType("SessionId", uuid.UUID)


@dataclass(frozen=True)
class Origin:
    """Where a piece of text came from. Filled in by the kernel, never by a model."""

    host: str
    machine: str
