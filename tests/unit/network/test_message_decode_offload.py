"""Regression tests for offloading expensive incoming message decodes from the
event loop.

PeerSharesReply messages on established peer message connections are decoded
in a bounded worker thread pool (see
``connection.MAX_CONCURRENT_LARGE_MESSAGE_DECODES``) so large compressed share
listings no longer stall the loop. All other messages keep the synchronous
on-loop decode path, including search reply admission.
"""
import asyncio
import threading
from asyncio import IncompleteReadError
from unittest.mock import AsyncMock, Mock

import pytest

from aioslsk.exceptions import MessageDeserializationError, SearchReplyRejected
from aioslsk.network.connection import (
    MAX_CONCURRENT_LARGE_MESSAGE_DECODES,
    ConnectionState,
    PeerConnection,
    PeerConnectionState,
    PeerConnectionType,
    ServerConnection,
)
from aioslsk.protocol import obfuscation
from aioslsk.protocol.messages import (
    DistributedBranchLevel,
    LeaveRoom,
    PeerInit,
    PeerPlaceInQueueRequest,
    PeerSearchReply,
    PeerSharesReply,
)
from aioslsk.protocol.primitives import DirectoryData, FileData

OBFUSCATION_KEY = bytes.fromhex('12345678')


@pytest.fixture
def network():
    nw = Mock()
    nw.on_state_changed = AsyncMock()
    nw.on_peer_accepted = AsyncMock()
    nw.on_message_received = AsyncMock()
    nw.search_reply_filter = None
    return nw


def make_shares_reply(directories=10, files_per_directory=20):
    return PeerSharesReply.Request(directories=[
        DirectoryData(
            f'dir_{d}',
            [FileData(1, f'file_{d}_{f}.mp3', 1000 + f, 'mp3', [])
             for f in range(files_per_directory)]
        )
        for d in range(directories)
    ])


def make_search_reply(ticket=7):
    return PeerSearchReply.Request(
        username='peer0',
        ticket=ticket,
        results=[FileData(1, 'file.mp3', 1000, 'mp3', [])],
        has_slots_free=True,
        avg_speed=100,
        queue_size=0
    )


def serialize_raw(message, obfuscated):
    raw = message.serialize()
    return obfuscation.encode(raw, key=OBFUSCATION_KEY) if obfuscated else raw


def make_peer_connection(network, raw_messages, obfuscated=False,
                         connection_type=PeerConnectionType.PEER,
                         connection_state=PeerConnectionState.ESTABLISHED,
                         eof=False):
    connection = PeerConnection(
        '1.2.3.4', 1234, network,
        obfuscated=obfuscated, connection_type=connection_type
    )
    connection.state = ConnectionState.CONNECTED
    connection.connection_state = connection_state

    header_size = 8 if obfuscated else 4
    chunks = []
    for raw in raw_messages:
        chunks.extend((raw[:header_size], raw[header_size:]))
    if eof:
        chunks.append(IncompleteReadError(b'', header_size))

    connection._reader = Mock()
    connection._reader.readexactly = AsyncMock(side_effect=chunks)
    return connection


def spy_on_decode(connection, record):
    """Wrap ``connection.decode_message_data``, appending the id of the thread
    the decode runs on to ``record``"""
    original_decode = connection.decode_message_data

    def spy(data):
        record.append(threading.get_ident())
        return original_decode(data)

    connection.decode_message_data = spy


class TestSharesReplyOffload:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('obfuscated', [False, True])
    async def test_shares_reply_decoded_off_loop(self, network, obfuscated):
        loop_thread = threading.get_ident()
        message = make_shares_reply()
        connection = make_peer_connection(
            network, [serialize_raw(message, obfuscated)], obfuscated=obfuscated)
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        result = await connection.receive_message_object()

        assert result == message
        assert len(decode_threads) == 1
        assert decode_threads[0] != loop_thread

    @pytest.mark.asyncio
    @pytest.mark.parametrize('obfuscated', [False, True])
    async def test_corrupt_shares_reply_raises_deserialization_error(self, network, obfuscated):
        message = make_shares_reply()
        raw = bytearray(serialize_raw(message, obfuscated))
        # Break the zlib checksum while keeping the header and message id
        # intact, so the message is still identified as a shares reply
        raw[-1] ^= 0xFF
        connection = make_peer_connection(network, [bytes(raw)], obfuscated=obfuscated)

        with pytest.raises(MessageDeserializationError):
            await connection.receive_message_object()


class TestOtherMessagesStayOnLoop:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('obfuscated', [False, True])
    async def test_established_peer_other_message(self, network, obfuscated):
        loop_thread = threading.get_ident()
        message = PeerPlaceInQueueRequest.Request('file.mp3')
        connection = make_peer_connection(
            network, [serialize_raw(message, obfuscated)], obfuscated=obfuscated)
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        result = await connection.receive_message_object()

        assert result == message
        assert decode_threads == [loop_thread]

    @pytest.mark.asyncio
    async def test_peer_init_message(self, network):
        loop_thread = threading.get_ident()
        message = PeerInit.Request('user', 'P', 1)
        connection = make_peer_connection(
            network, [message.serialize()],
            connection_state=PeerConnectionState.AWAITING_INIT)
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        result = await connection.receive_message_object()

        assert result == message
        assert decode_threads == [loop_thread]

    @pytest.mark.asyncio
    async def test_distributed_message(self, network):
        loop_thread = threading.get_ident()
        message = DistributedBranchLevel.Request(1)
        connection = make_peer_connection(
            network, [message.serialize()],
            connection_type=PeerConnectionType.DISTRIBUTED)
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        result = await connection.receive_message_object()

        assert result == message
        assert decode_threads == [loop_thread]

    @pytest.mark.asyncio
    async def test_server_connection_message(self, network):
        loop_thread = threading.get_ident()
        message = LeaveRoom.Response('room')
        connection = ServerConnection('1.2.3.4', 1234, network)
        connection.state = ConnectionState.CONNECTED
        raw = message.serialize()
        connection._reader = Mock()
        connection._reader.readexactly = AsyncMock(side_effect=[raw[:4], raw[4:]])
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        result = await connection.receive_message_object()

        assert result == message
        assert decode_threads == [loop_thread]


class TestSearchReplyAdmissionUnchanged:

    @pytest.mark.asyncio
    async def test_rejected_search_reply_raises_on_loop(self, network):
        loop_thread = threading.get_ident()
        network.search_reply_filter = Mock(return_value=False)
        message = make_search_reply(ticket=7)
        connection = make_peer_connection(network, [message.serialize()])
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        with pytest.raises(SearchReplyRejected):
            await connection.receive_message_object()

        network.search_reply_filter.assert_called_once_with(7)
        assert decode_threads == [loop_thread]

    @pytest.mark.asyncio
    async def test_accepted_search_reply_decoded_on_loop(self, network):
        loop_thread = threading.get_ident()
        network.search_reply_filter = Mock(return_value=True)
        message = make_search_reply(ticket=7)
        connection = make_peer_connection(network, [message.serialize()])
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        result = await connection.receive_message_object()

        assert result == message
        network.search_reply_filter.assert_called_once_with(7)
        assert decode_threads == [loop_thread]


class TestReaderLoopOrdering:

    @pytest.mark.asyncio
    async def test_order_and_callbacks_preserved(self, network):
        loop_thread = threading.get_ident()
        shares_reply = make_shares_reply()
        queue_request = PeerPlaceInQueueRequest.Request('file.mp3')
        connection = make_peer_connection(
            network,
            [shares_reply.serialize(), queue_request.serialize()],
            eof=True
        )
        decode_threads = []
        spy_on_decode(connection, decode_threads)

        received = []
        callback_threads = []

        async def record(message, conn):
            received.append(message)
            callback_threads.append(threading.get_ident())

        network.on_message_received = AsyncMock(side_effect=record)

        await connection._message_reader_loop()

        assert received == [shares_reply, queue_request]
        assert callback_threads == [loop_thread, loop_thread]
        assert len(decode_threads) == 2
        assert decode_threads[0] != loop_thread
        assert decode_threads[1] == loop_thread


class TestBoundedConcurrency:

    @pytest.mark.asyncio
    async def test_concurrent_large_decodes_are_bounded(self, network):
        loop_thread = threading.get_ident()
        message = make_shares_reply()
        raw = message.serialize()
        connections = [make_peer_connection(network, [raw]) for _ in range(4)]

        lock = threading.Lock()
        started = 0
        workers_busy = threading.Event()
        release = threading.Event()
        loop_decodes = []

        for connection in connections:
            original_decode = connection.decode_message_data

            def make_spy(orig):
                def spy(data):
                    nonlocal started
                    if threading.get_ident() == loop_thread:
                        # Never block the loop; record and fail the test instead
                        loop_decodes.append(data)
                        return orig(data)
                    with lock:
                        started += 1
                        if started >= MAX_CONCURRENT_LARGE_MESSAGE_DECODES:
                            workers_busy.set()
                    release.wait(timeout=10)
                    return orig(data)

                return spy

            connection.decode_message_data = make_spy(original_decode)

        tasks = [asyncio.create_task(c.receive_message_object()) for c in connections]
        try:
            for _ in range(200):
                if workers_busy.is_set():
                    break
                await asyncio.sleep(0.01)
            assert workers_busy.is_set()
            # While the pool workers are blocked no additional decode may start
            await asyncio.sleep(0.1)
            with lock:
                assert started == MAX_CONCURRENT_LARGE_MESSAGE_DECODES
            assert not loop_decodes
        finally:
            release.set()
            results = await asyncio.gather(*tasks, return_exceptions=True)

        assert all(result == message for result in results)


class TestPeekMessageId:

    @pytest.mark.parametrize('obfuscated', [False, True])
    def test_peek_matches_full_decode(self, network, obfuscated):
        connection = make_peer_connection(network, [], obfuscated=obfuscated)
        messages = [
            make_shares_reply(directories=2, files_per_directory=3),
            make_search_reply(),
            PeerPlaceInQueueRequest.Request('file.mp3'),
        ]

        for message in messages:
            raw = serialize_raw(message, obfuscated)
            peeked = connection._peek_message_id(raw)
            decoded = connection.decode_message_data(raw)
            assert peeked == int(decoded.MESSAGE_ID), type(message).__name__

    def test_too_short_data_returns_none(self, network):
        unobfuscated = make_peer_connection(network, [], obfuscated=False)
        assert unobfuscated._peek_message_id(b'\x00' * 7) is None

        obfuscated = make_peer_connection(network, [], obfuscated=True)
        assert obfuscated._peek_message_id(b'\x00' * 11) is None


class TestObfuscatedPrefixKeystream:

    @pytest.mark.parametrize(
        'plain_size', [8, 12, 16, 64, 124, 125, 128, 129, 1024, 65536])
    def test_prefix_decode_matches_full_decode(self, plain_size):
        """The message id peek de-obfuscates only a 12-byte prefix of the raw
        message; the keystream of that prefix must match the full message
        keystream for the same bytes, across the key rotation boundary"""
        plain = (bytes(range(256)) * (plain_size // 256 + 1))[:plain_size]
        raw = obfuscation.encode(plain, key=OBFUSCATION_KEY)

        assert obfuscation.decode(raw) == plain
        assert obfuscation.decode(raw[:12]) == plain[:8]
