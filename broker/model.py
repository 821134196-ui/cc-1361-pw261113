"""Immutable-ish result/delivery dataclasses shared by broker and clients."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Message:
    id: int
    topic: str
    log_id: str
    offset: int
    key: str
    seq: int
    idem_key: str
    payload: str
    created_ns: int

    @classmethod
    def from_row(cls, row: dict) -> "Message":
        return cls(
            id=row["id"], topic=row["topic"], log_id=row["log_id"],
            offset=row["offset"], key=row["key"], seq=row["seq"],
            idem_key=row["idem_key"], payload=row["payload"],
            created_ns=row["created_ns"],
        )


@dataclass(frozen=True)
class ProduceResult:
    message: Message
    deduplicated: bool
    wait_ms: float
    attempts: int = 1

    @property
    def log_id(self) -> str:
        return self.message.log_id

    @property
    def offset(self) -> int:
        return self.message.offset


@dataclass(frozen=True)
class Delivery:
    """A leased message handed to a consumer for processing."""

    message: Message
    delivery_id: int
    epoch: int
    attempt: int

    @property
    def group_log_offset(self) -> tuple[str, int]:
        return (self.message.log_id, self.message.offset)

    def __getattr__(self, name):
        # Convenience: d.key / d.seq / d.log_id / d.offset delegate to message.
        return getattr(self.message, name)


@dataclass(frozen=True)
class AckResult:
    acked: bool
    already_acked: bool = False
    late_stale_epoch: bool = False
    cursor_offset: int | None = None


@dataclass(frozen=True)
class TakeoverResult:
    group_id: str
    epoch: int
    reclaimed: int
