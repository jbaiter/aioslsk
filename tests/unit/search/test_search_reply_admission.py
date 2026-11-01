"""Search admission must reject unused tickets before decoding any file data."""
import asyncio
import struct
import zlib
from unittest.mock import AsyncMock, Mock, patch

import pytest

from aioslsk.events import EventBus, SearchResultEvent
from aioslsk.exceptions import MessageDeserializationError, SearchReplyRejected
from aioslsk.network.connection import (
    CloseReason, PeerConnection, PeerConnectionState, PeerConnectionType,
)
from aioslsk.network.network import Network
from aioslsk.protocol import messages
from aioslsk.protocol.messages import PeerInit, PeerPlaceInQueueRequest, PeerSearchReply
from aioslsk.protocol.obfuscation import encode
from aioslsk.protocol.primitives import Attribute, FileData
from aioslsk.search.manager import SearchManager
from aioslsk.search.model import SearchRequest
from aioslsk.settings import Settings, WishlistSettingEntry


@pytest.fixture
def manager():
    settings = Settings(credentials={'username': 'self', 'password': 'secret'})
    settings.searches.send.request_timeout = 0
    settings.searches.send.wishlist_request_timeout = 0
    bus = EventBus()
    network = Network(settings, bus)
    network.send_server_messages = AsyncMock()
    return SearchManager(settings, bus, Mock(), Mock(), network)


def reply(ticket=7, username='peer'):
    return PeerSearchReply.Request(
        username, ticket, [FileData(0, 'album\\one.flac', 10, '', [Attribute(1, 20)])],
        True, 1000, 0, locked_results=[FileData(0, 'locked.flac', 20, '', [])])


def connection(manager):
    conn = PeerConnection('127.0.0.1', 1234, manager._network)
    conn.connection_state = PeerConnectionState.ESTABLISHED
    return conn


def packet(payload):
    compressed = zlib.compress(payload)
    return struct.pack('<II', len(compressed) + 4, 9) + compressed


@pytest.mark.parametrize('username', ['', 'peer', '音楽', 'x' * 100_000])
def test_ticket_probe_matches_full_decoder(username):
    message = reply(username=username)
    data = message.serialize()
    assert PeerSearchReply.Request.deserialize_ticket(0, data) == message.ticket
    assert PeerSearchReply.Request.deserialize(0, data) == message
    assert PeerSearchReply.Request.deserialize_ticket(6, b'prefix' + data) == message.ticket


@pytest.mark.parametrize('obfuscated', [False, True])
def test_rejected_ticket_never_calls_body_decoder(manager, obfuscated):
    conn = connection(manager)
    conn.obfuscated = obfuscated
    data = reply().serialize()
    if obfuscated:
        data = encode(data)
    with patch.object(PeerSearchReply.Request, 'deserialize', side_effect=AssertionError('body decoded')):
        with pytest.raises(SearchReplyRejected) as exc:
            conn.decode_message_data(data)
    assert exc.value.ticket == 7


def test_probe_only_inflates_header_with_bounded_intermediate_buffers(manager, monkeypatch):
    message = reply(username='x' * 20_000)
    message.results *= 20_000
    data = message.serialize()
    original_factory = zlib.decompressobj
    calls = []

    class Decompressor:
        def __init__(self):
            self.inner = original_factory()

        @property
        def unconsumed_tail(self):
            return self.inner.unconsumed_tail

        def decompress(self, data, max_length):
            output = self.inner.decompress(data, max_length)
            calls.append((len(data), max_length, len(output)))
            return output

    monkeypatch.setattr(messages.zlib, 'decompressobj', Decompressor)
    with pytest.raises(SearchReplyRejected):
        connection(manager).decode_message_data(data)
    assert sum(call[2] for call in calls) == 4 + 20_000 + 4
    assert all(input_size <= 4096 and output_limit <= 4096 for input_size, output_limit, _ in calls)


def test_standalone_network_without_filter_keeps_full_decoding(manager):
    manager._network.search_reply_filter = None
    message = reply()
    assert connection(manager).decode_message_data(message.serialize()) == message


@pytest.mark.parametrize('obfuscated', [False, True])
def test_allowed_ticket_preserves_all_result_metadata(manager, obfuscated):
    manager.requests[7] = SearchRequest(7, 'query')
    conn = connection(manager)
    conn.obfuscated = obfuscated
    message = reply()
    data = message.serialize()
    assert conn.decode_message_data(encode(data) if obfuscated else data) == message


@pytest.mark.asyncio
async def test_rejected_reply_closes_connection_without_emitting_a_message(manager):
    conn = connection(manager)
    conn.receive_message = AsyncMock(return_value=reply().serialize())
    conn.disconnect = AsyncMock()
    conn._perform_message_callback = AsyncMock()
    await conn._message_reader_loop()
    conn.disconnect.assert_awaited_once_with(CloseReason.REQUESTED)
    conn._perform_message_callback.assert_not_awaited()


def test_unrelated_peer_messages_do_not_consult_admission(manager):
    conn = connection(manager)
    manager._network.search_reply_filter = Mock(side_effect=AssertionError('not a search reply'))
    message = PeerPlaceInQueueRequest.Request('album\\one.flac')
    assert conn.decode_message_data(message.serialize()) == message
    conn.connection_state = PeerConnectionState.AWAITING_INIT
    init = PeerInit.Request('peer', PeerConnectionType.PEER, 7)
    assert conn.decode_message_data(init.serialize()) == init


@pytest.mark.parametrize('payload', [b'', struct.pack('<I', 100) + b'short',
                                     struct.pack('<I', 1) + b'x' + b'\x01\x00'])
def test_malformed_headers_are_errors_not_intentional_rejections(manager, payload):
    with pytest.raises(MessageDeserializationError):
        connection(manager).decode_message_data(packet(payload))


def test_rejected_ticket_does_not_need_a_valid_body_but_allowed_ticket_does(manager):
    data = packet(struct.pack('<I', 4) + b'peer' + struct.pack('<I', 7) + b'invalid body')
    with pytest.raises(SearchReplyRejected):
        connection(manager).decode_message_data(data)
    manager.requests[7] = SearchRequest(7, 'query')
    with pytest.raises(MessageDeserializationError):
        connection(manager).decode_message_data(data)


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['global', 'room', 'user', 'wishlist'])
async def test_ticket_is_admitted_before_send_can_receive_an_answer(manager, mode):
    seen = []

    async def send(message):
        assert manager._network.search_reply_filter(message.ticket)
        assert manager.requests[message.ticket].timer is None
        decoded = connection(manager).decode_message_data(reply(message.ticket).serialize())
        seen.append(decoded.ticket)

    manager._network.send_server_messages.side_effect = send
    if mode == 'global':
        await manager.search('query')
    elif mode == 'room':
        await manager.search_room('room', 'query')
    elif mode == 'user':
        await manager.search_user('peer', 'query')
    else:
        manager._settings.searches.wishlist = [WishlistSettingEntry(query='query')]
        await manager._wishlist_job()
    assert seen == list(manager.requests)
    assert len(seen) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('error', [RuntimeError('send failed'), asyncio.CancelledError()])
async def test_send_failure_or_cancellation_does_not_leave_an_admitted_ticket(manager, error):
    manager._network.send_server_messages.side_effect = error
    with pytest.raises(type(error)):
        await manager.search('query')
    assert not manager.requests


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['remove', 'timeout', 'cap', 'session', 'stop'])
async def test_closed_tickets_reject_late_replies_and_keep_only_intended_snapshots(manager, action):
    request = await manager.search('query')
    request.results.append('retained snapshot')
    conn = connection(manager)
    decoded = conn.decode_message_data(reply(request.ticket).serialize())
    listener = AsyncMock()
    manager._event_bus.register(SearchResultEvent, listener)

    if action == 'remove':
        manager.remove_request(request)
    elif action == 'timeout':
        await manager._timeout_search_request(request)
    elif action == 'cap':
        manager.stop_receiving_results(request)
    elif action == 'session':
        await manager._on_session_destroyed(Mock())
    else:
        await manager.stop()

    assert not manager.accepts_results(request.ticket)
    with pytest.raises(SearchReplyRejected):
        conn.decode_message_data(reply(request.ticket).serialize())
    # Also reject a message parsed just before admission changed.
    conn.disconnect = AsyncMock()
    await manager._on_peer_search_reply(decoded, conn)
    listener.assert_not_awaited()
    assert request.results == ['retained snapshot']
    assert (request.ticket in manager.requests) == (action not in {'remove', 'timeout'})


@pytest.mark.asyncio
async def test_removal_cancels_timer_and_stale_timeout_is_harmless(manager):
    manager._settings.searches.send.request_timeout = 3600
    request = await manager.search('query')
    timer_task = request.timer._task
    manager.remove_request(request.ticket)
    await asyncio.gather(timer_task, return_exceptions=True)
    assert timer_task.cancelled()
    await manager._timeout_search_request(request)
    assert not manager.requests


@pytest.mark.asyncio
async def test_stop_cancels_request_timers_without_discarding_snapshots(manager):
    manager._settings.searches.send.request_timeout = 3600
    request = await manager.search('query')
    timer_task = request.timer._task
    cancelled = await manager.stop()
    await asyncio.gather(*cancelled, return_exceptions=True)
    assert timer_task in cancelled
    assert timer_task.cancelled()
    assert manager.requests[request.ticket] is request
    assert not request.accept_results


@pytest.mark.asyncio
async def test_store_results_false_still_accepts_and_emits_live_results(manager):
    manager._settings.searches.send.store_results = False
    request = await manager.search('query')
    listener = AsyncMock()
    manager._event_bus.register(SearchResultEvent, listener)
    conn = connection(manager)
    conn.disconnect = AsyncMock()
    decoded = conn.decode_message_data(reply(request.ticket).serialize())
    await manager._on_peer_search_reply(decoded, conn)
    listener.assert_awaited_once()
    assert request.results == []
    assert manager.accepts_results(request.ticket)


def test_admission_is_per_runtime(manager):
    other = SearchManager(manager._settings, EventBus(), Mock(), Mock(),
                          Network(manager._settings, EventBus()))
    manager.requests[7] = SearchRequest(7, 'first')
    other.requests[7] = SearchRequest(7, 'second')
    manager.stop_receiving_results(7)
    with pytest.raises(SearchReplyRejected):
        connection(manager).decode_message_data(reply().serialize())
    assert connection(other).decode_message_data(reply().serialize()) == reply()
