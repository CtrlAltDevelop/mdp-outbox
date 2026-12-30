"""Trade sources: each one turns a feed's wire format into normalized trades."""

from collections.abc import AsyncIterator, Sequence
from typing import Protocol, runtime_checkable

from mdp.normalizer import SourceEvent


class TradeSource(Protocol):
    """Anything that yields trades (and rejections) until it is cancelled.

    A source owns its connection: it reconnects on its own and only stops when
    the task iterating it is cancelled. Rejections are yielded rather than
    raised so one garbled message never tears down a healthy connection.
    """

    @property
    def name(self) -> str: ...

    def events(self) -> AsyncIterator[SourceEvent]: ...


@runtime_checkable
class AcknowledgedSource(TradeSource, Protocol):
    """A source that keeps each message until told that its events are safely stored."""

    def deliveries(self) -> AsyncIterator[tuple[list[SourceEvent], str]]:
        """Each message's events, and the token that acknowledges it."""
        ...

    async def acknowledge(self, tokens: Sequence[str]) -> None: ...
