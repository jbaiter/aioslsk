"""Admission is enforced on real peer sockets, not only direct parser calls."""
import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from aioslsk.events import SearchResultEvent
from aioslsk.network.connection import ConnectionState
from aioslsk.protocol.messages import PeerSearchReply
from aioslsk.protocol.primitives import FileData
from aioslsk.search.model import SearchRequest
from .utils import wait_until_clients_initialized, wait_for_listener_awaited


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['cap', 'remove'])
async def test_peer_reply_is_delivered_then_rejected_before_decoding(
        mock_server, client_1, client_2, action):
    await wait_until_clients_initialized(mock_server, amount=2)
    request = SearchRequest(1234, 'query')
    client_1.searches.requests[request.ticket] = request
    listener = AsyncMock()
    client_1.events.register(SearchResultEvent, listener)

    message = PeerSearchReply.Request(
        client_2.settings.credentials.username, request.ticket,
        [FileData(0, 'album\\one.flac', 10, '', [])], True, 1000, 0)

    async def send_and_wait_for_close():
        connection = await client_2.network.create_peer_connection(
            client_1.settings.credentials.username, 'P')
        await connection.send_message(message)
        async with asyncio.timeout(5):
            while connection.state != ConnectionState.CLOSED:
                await asyncio.sleep(0.01)

    await send_and_wait_for_close()
    event = await wait_for_listener_awaited(listener)
    assert event.result.shared_items == message.results
    assert len(request.results) == 1

    if action == 'cap':
        client_1.searches.stop_receiving_results(request)
    else:
        client_1.searches.remove_request(request)

    with patch.object(PeerSearchReply.Request, 'deserialize', wraps=PeerSearchReply.Request.deserialize) as decode:
        await send_and_wait_for_close()
        decode.assert_not_called()
    assert listener.await_count == 1
    assert len(request.results) == 1
