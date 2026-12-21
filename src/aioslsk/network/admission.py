"""Admission control for outgoing peer TCP connection attempts.

Every outgoing peer connection opens a new TCP flow, which costs a NAT/state
table entry on every router between us and the peer. A single broad search can
make thousands of firewalled peers ask us (via ``ConnectToPeer``) to connect to
them within seconds. Answering all of them at once can flood consumer routers
with half-open connections.

:class:`ConnectAdmission` bounds that burst:

* ``max_concurrent``: maximum number of TCP connect attempts in flight
* ``rate``: maximum number of new connect attempts per second (token bucket
  with a burst of one second worth of tokens)
* ``max_queued_low``: maximum number of low priority waiters (search-reply
  ``ConnectToPeer`` requests). Further low priority requests are rejected
  immediately instead of queueing work nobody will be waiting for anymore

Waiters are served by priority first, then FIFO. Only the connect phase holds
an admission slot; established connections do not count against the limit.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
import enum
import heapq
import itertools
import time
from typing import Optional

from ..exceptions import ConnectionAdmissionError


class ConnectPriority(enum.IntEnum):
    """Priority of an outgoing connection attempt, lower is served first"""
    HIGH = 0
    """Connections we initiate ourselves and file transfer connections"""
    NORMAL = 1
    """Distributed network connections requested by other peers"""
    LOW = 2
    """Peer (search reply / browse) connections requested by other peers"""


@dataclass
class ConnectAdmissionStats:
    active: int = 0
    """Connect attempts currently holding a slot"""
    queued: int = 0
    """Connect attempts currently waiting for a slot"""
    admitted: int = 0
    """Total connect attempts admitted"""
    rejected: int = 0
    """Total connect attempts rejected because the low priority queue was full"""
    expired: int = 0
    """Total connect attempts that waited longer than their maximum wait"""


class ConnectAdmission:

    def __init__(
        self,
        max_concurrent: int = 0,
        rate: float = 0,
        max_queued_low: int = 0,
        clock=time.monotonic
    ):
        """
        :param max_concurrent: maximum concurrent connect attempts (0 means
            unlimited)
        :param rate: maximum connect attempts per second (0 means unlimited)
        :param max_queued_low: maximum amount of queued low priority attempts
            (0 means unlimited)
        """
        self.max_concurrent: int = max(0, max_concurrent)
        self.rate: float = max(0.0, rate)
        self.max_queued_low: int = max(0, max_queued_low)
        self._clock = clock

        self._burst: float = max(1.0, self.rate)
        self._tokens: float = self._burst
        self._last_refill: float = self._clock()

        self._active: int = 0
        self._seq = itertools.count()
        self._waiters: list[tuple[int, int, asyncio.Future]] = []
        self._timer: Optional[asyncio.TimerHandle] = None

        self._admitted: int = 0
        self._rejected: int = 0
        self._expired: int = 0

    @property
    def enabled(self) -> bool:
        return bool(self.max_concurrent or self.rate)

    @property
    def stats(self) -> ConnectAdmissionStats:
        return ConnectAdmissionStats(
            active=self._active,
            queued=self._count_queued(ConnectPriority.HIGH),
            admitted=self._admitted,
            rejected=self._rejected,
            expired=self._expired,
        )

    @asynccontextmanager
    async def slot(
        self,
        priority: ConnectPriority = ConnectPriority.HIGH,
        max_wait: Optional[float] = None
    ) -> AsyncIterator[None]:
        """Context manager holding an admission slot for the duration of the
        block

        :raise ConnectionAdmissionError: when the attempt was rejected or
            waited longer than ``max_wait`` seconds
        """
        await self.acquire(priority, max_wait=max_wait)
        try:
            yield
        finally:
            self.release()

    async def acquire(
        self,
        priority: ConnectPriority = ConnectPriority.HIGH,
        max_wait: Optional[float] = None
    ):
        """Waits for an admission slot. The caller must call :meth:`release`
        when the connect attempt has finished (successful or not)

        :raise ConnectionAdmissionError: when the attempt was rejected or
            waited longer than ``max_wait`` seconds
        """
        if not self.enabled:
            self._active += 1
            self._admitted += 1
            return

        if not self._has_waiters() and self._try_take():
            return

        if priority >= ConnectPriority.LOW and self.max_queued_low:
            queued_low = self._count_queued(ConnectPriority.LOW)
            if queued_low >= self.max_queued_low:
                self._rejected += 1
                raise ConnectionAdmissionError(
                    f"connect admission queue full ({queued_low} queued)")

        future: asyncio.Future = asyncio.get_running_loop().create_future()
        heapq.heappush(self._waiters, (int(priority), next(self._seq), future))
        self._dispatch()

        try:
            if max_wait is not None:
                async with asyncio.timeout(max_wait):
                    await future
            else:
                await future

        except BaseException as exc:
            if future.done() and not future.cancelled():
                # Slot was granted but we got cancelled / timed out before
                # resuming: give the slot back
                self.release()
            else:
                future.cancel()
                self._dispatch()

            if isinstance(exc, TimeoutError):
                self._expired += 1
                raise ConnectionAdmissionError(
                    f"connect admission wait exceeded {max_wait}s") from exc
            raise

    def release(self):
        self._active = max(0, self._active - 1)
        self._dispatch()

    def close(self):
        """Cancels all waiters and pending timers"""
        if self._timer:
            self._timer.cancel()
            self._timer = None
        for _, _, future in self._waiters:
            future.cancel()
        self._waiters.clear()

    def _count_queued(self, min_priority: ConnectPriority) -> int:
        return sum(
            1 for priority, _, future in self._waiters
            if priority >= min_priority and not future.done()
        )

    def _has_waiters(self) -> bool:
        self._prune()
        return bool(self._waiters)

    def _prune(self):
        while self._waiters and self._waiters[0][2].done():
            heapq.heappop(self._waiters)

    def _refill(self):
        if not self.rate:
            return
        now = self._clock()
        elapsed = now - self._last_refill
        self._last_refill = now
        self._tokens = min(self._burst, self._tokens + elapsed * self.rate)

    def _concurrency_available(self) -> bool:
        return not self.max_concurrent or self._active < self.max_concurrent

    def _try_take(self) -> bool:
        if not self._concurrency_available():
            return False
        if self.rate:
            self._refill()
            if self._tokens < 1:
                return False
            self._tokens -= 1
        self._active += 1
        self._admitted += 1
        return True

    def _dispatch(self):
        if self._timer:
            self._timer.cancel()
            self._timer = None

        while self._has_waiters():
            if not self._try_take():
                break
            _, _, future = heapq.heappop(self._waiters)
            future.set_result(None)

        # Concurrency is available but we ran out of tokens: wake up when the
        # next token becomes available
        if self._has_waiters() and self._concurrency_available() and self.rate:
            delay = max(0.0, (1 - self._tokens) / self.rate)
            self._timer = asyncio.get_running_loop().call_later(
                delay, self._dispatch)
