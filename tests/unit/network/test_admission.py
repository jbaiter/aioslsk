import asyncio

import pytest

from aioslsk.exceptions import ConnectionAdmissionError
from aioslsk.network.admission import ConnectAdmission, ConnectPriority


class FakeClock:

    def __init__(self):
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


async def _settle():
    for _ in range(5):
        await asyncio.sleep(0)


class TestConnectAdmission:

    @pytest.mark.asyncio
    async def test_disabled_admitsEverything(self):
        admission = ConnectAdmission()
        for _ in range(100):
            await admission.acquire(ConnectPriority.LOW)
        assert admission.stats.active == 100
        assert not admission.enabled

    @pytest.mark.asyncio
    async def test_concurrency_limitsActiveSlots(self):
        admission = ConnectAdmission(max_concurrent=2)
        await admission.acquire()
        await admission.acquire()

        third = asyncio.create_task(admission.acquire())
        await _settle()
        assert not third.done()
        assert admission.stats.queued == 1

        admission.release()
        await asyncio.wait_for(third, 1)
        assert admission.stats.active == 2
        assert admission.stats.queued == 0

    @pytest.mark.asyncio
    async def test_priority_servesHighBeforeLow(self):
        admission = ConnectAdmission(max_concurrent=1)
        await admission.acquire()

        order = []

        async def waiter(name, priority):
            await admission.acquire(priority)
            order.append(name)

        low = asyncio.create_task(waiter('low', ConnectPriority.LOW))
        await _settle()
        normal = asyncio.create_task(waiter('normal', ConnectPriority.NORMAL))
        await _settle()
        high = asyncio.create_task(waiter('high', ConnectPriority.HIGH))
        await _settle()

        for _ in range(3):
            admission.release()
            await _settle()

        await asyncio.wait_for(asyncio.gather(low, normal, high), 1)
        assert order == ['high', 'normal', 'low']

    @pytest.mark.asyncio
    async def test_lowQueueFull_rejectsImmediately(self):
        admission = ConnectAdmission(max_concurrent=1, max_queued_low=2)
        await admission.acquire()
        waiters = [
            asyncio.create_task(admission.acquire(ConnectPriority.LOW))
            for _ in range(2)
        ]
        await _settle()

        with pytest.raises(ConnectionAdmissionError):
            await admission.acquire(ConnectPriority.LOW)
        assert admission.stats.rejected == 1

        # Higher priority attempts are never rejected for a full queue
        high = asyncio.create_task(admission.acquire(ConnectPriority.HIGH))
        await _settle()
        assert not high.done()

        for task in [*waiters, high]:
            task.cancel()
        await asyncio.gather(*waiters, high, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_maxWait_expiresAndFreesQueueSpace(self):
        admission = ConnectAdmission(max_concurrent=1, max_queued_low=1)
        await admission.acquire()

        with pytest.raises(ConnectionAdmissionError):
            await admission.acquire(ConnectPriority.LOW, max_wait=0.01)
        assert admission.stats.expired == 1
        assert admission.stats.queued == 0

        # Queue space was freed: this one is queued instead of rejected
        task = asyncio.create_task(admission.acquire(ConnectPriority.LOW))
        await _settle()
        assert admission.stats.queued == 1
        admission.release()
        await asyncio.wait_for(task, 1)
        assert admission.stats.active == 1

    @pytest.mark.asyncio
    async def test_cancelledWaiter_doesNotLeakSlot(self):
        admission = ConnectAdmission(max_concurrent=1)
        await admission.acquire()
        task = asyncio.create_task(admission.acquire())
        await _settle()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

        admission.release()
        assert admission.stats.active == 0
        await asyncio.wait_for(admission.acquire(), 1)
        assert admission.stats.active == 1

    @pytest.mark.asyncio
    async def test_grantedThenCancelled_returnsSlot(self):
        admission = ConnectAdmission(max_concurrent=1)
        await admission.acquire()
        task = asyncio.create_task(admission.acquire())
        await _settle()

        # Grant the slot and cancel before the waiter resumes
        admission.release()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

        assert admission.stats.active == 0

    @pytest.mark.asyncio
    async def test_rate_limitsAdmissionsPerSecond(self):
        clock = FakeClock()
        admission = ConnectAdmission(rate=2, clock=clock)

        # Burst of one second worth of tokens
        await admission.acquire()
        await admission.acquire()

        task = asyncio.create_task(admission.acquire())
        await _settle()
        assert not task.done()

        # Half a second later one token is available again; the timer
        # scheduled by the admission re-dispatches
        clock.now += 0.5
        await asyncio.wait_for(task, 1)
        assert admission.stats.admitted == 3

    @pytest.mark.asyncio
    async def test_slot_releasesOnError(self):
        admission = ConnectAdmission(max_concurrent=1)
        with pytest.raises(RuntimeError):
            async with admission.slot():
                assert admission.stats.active == 1
                raise RuntimeError()
        assert admission.stats.active == 0

    @pytest.mark.asyncio
    async def test_close_cancelsWaiters(self):
        admission = ConnectAdmission(max_concurrent=1)
        await admission.acquire()
        task = asyncio.create_task(admission.acquire())
        await _settle()
        admission.close()
        with pytest.raises(asyncio.CancelledError):
            await task
