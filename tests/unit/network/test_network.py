import asyncio
import pytest
from unittest.mock import AsyncMock, Mock
from typing import Optional

from aioslsk.events import EventBus, PeerInitializedEvent
from aioslsk.exceptions import (
    ConnectionFailedError,
    ConnectionWriteError,
    ListeningConnectionFailedError,
    PeerConnectionError,
)
from aioslsk.network.connection import CloseReason
from aioslsk.network.network import Network, ListeningConnectionErrorMode, PeerFuture
from aioslsk.protocol.messages import GetPeerAddress, PeerPierceFirewall
from aioslsk.settings import Settings


DEFAULT_SETTINGS = {
    'credentials': {
        'username': 'user0',
        'password': 'pw'
    },
    'network': {
        'server': {
            'hostname': 'server.slsk.org',
            'port': 2234
        },
        'listening': {
            'error_mode': 'all',
            'port': 10000,
            'obfuscated_port': 10001
        },
        'peer': {
            'obfuscate': False
        },
        'limits': {
            'upload_speed_kbps': 0,
            'download_speed_kbps': 0
        }
    },
    'debug': {
        'ip_overrides': {}
    }
}


class TestNetworkManager:

    def _create_network(self, settings: Optional[Settings] = None) -> Network:
        sett = settings or Settings(**DEFAULT_SETTINGS)
        network = Network(sett, EventBus())
        network.server_connection = Mock()

        return network

    @pytest.mark.parametrize(
        'clear_port,obfuscated_port,prefer_obfuscated,expected',
        [
            # No ports should raise an error before the method is ever called
            (1, 0, False, (1, False)),
            (1, 0, True, (1, False)),
            (0, 2, False, (2, True)),
            (0, 2, True, (2, True)),
            (1, 2, False, (1, False)),
            (1, 2, True, (2, True)),
        ]
    )
    def test_selectPort(self, clear_port: int, obfuscated_port: int, prefer_obfuscated: bool, expected: tuple[int, bool]):
        network = self._create_network()
        network._settings.network.peer.obfuscate = prefer_obfuscated
        actual = network.select_port(clear_port, obfuscated_port)
        assert expected == actual

    @pytest.mark.asyncio
    async def test_connectListeningPorts(self):
        network = self._create_network()
        network.listening_connections[0].connect = AsyncMock()
        network.listening_connections[1].connect = AsyncMock()

        await network.connect_listening_ports()
        network.listening_connections[0].connect.assert_awaited_once()
        network.listening_connections[1].connect.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_connectListeningPorts_onePort(self):
        settings = Settings(**DEFAULT_SETTINGS)
        settings.network.listening.obfuscated_port = 0
        network = self._create_network(settings)

        network.listening_connections[0].connect = AsyncMock()
        assert network.listening_connections[1] is None

        await network.connect_listening_ports()
        network.listening_connections[0].connect.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_connectListeningPorts_errorModeAll(self):
        settings = Settings(**DEFAULT_SETTINGS)
        settings.network.listening.error_mode = ListeningConnectionErrorMode.ALL
        network = self._create_network(settings)
        network.listening_connections[0].disconnect = AsyncMock()
        network.listening_connections[1].disconnect = AsyncMock()

        network.listening_connections[0].connect = AsyncMock(side_effect=ConnectionFailedError)
        network.listening_connections[1].connect = AsyncMock(side_effect=ConnectionFailedError)

        await self.verify_error_and_disconnect(network)

    @pytest.mark.asyncio
    async def test_connectListeningPorts_errorModeAny(self):
        settings = Settings(**DEFAULT_SETTINGS)
        settings.network.listening.error_mode = ListeningConnectionErrorMode.ANY
        network = self._create_network(settings)

        network.listening_connections[0].connect = AsyncMock()
        network.listening_connections[1].connect = AsyncMock(side_effect=ConnectionFailedError)
        network.listening_connections[0].disconnect = AsyncMock()
        network.listening_connections[1].disconnect = AsyncMock()

        await self.verify_error_and_disconnect(network)

    @pytest.mark.asyncio
    async def test_connectListeningPorts_errorModeClear(self):
        settings = Settings(**DEFAULT_SETTINGS)
        settings.network.listening.error_mode = ListeningConnectionErrorMode.CLEAR
        network = self._create_network(settings)

        network.listening_connections[0].connect = AsyncMock(side_effect=ConnectionFailedError)
        network.listening_connections[1].connect = AsyncMock()
        network.listening_connections[0].disconnect = AsyncMock()
        network.listening_connections[1].disconnect = AsyncMock()

        await self.verify_error_and_disconnect(network)

    async def verify_error_and_disconnect(self, network: Network):
        with pytest.raises(ListeningConnectionFailedError):
            await network.connect_listening_ports()

        network.listening_connections[0].disconnect.assert_awaited_once()
        network.listening_connections[1].disconnect.assert_awaited_once()

    def _create_response_network(self) -> Network:
        network = self._create_network()
        network.server_connection = network.create_server_connection()
        return network

    @staticmethod
    def _peer_address_response() -> GetPeerAddress.Response:
        return GetPeerAddress.Response(
            username='peer0',
            ip='127.0.0.1',
            port=2234
        )

    @pytest.mark.parametrize('stale_state', ['done', 'cancelled'])
    @pytest.mark.asyncio
    async def test_on_message_received_skips_stale_waiter(
            self, stale_state: str):
        network = self._create_response_network()
        connection = network.server_connection
        response = self._peer_address_response()
        stale = network.create_server_response_future(
            GetPeerAddress.Response,
            fields={'username': 'peer0'}
        )
        if stale_state == 'done':
            stale.set_result((connection, response))
        else:
            stale.cancel()
        live = network.create_server_response_future(
            GetPeerAddress.Response,
            fields={'username': 'peer0'}
        )

        assert stale in network._expected_response_futures

        await network.on_message_received(response, connection)

        assert live.done()
        assert live.result() == (connection, response)

    @pytest.mark.asyncio
    async def test_on_message_received_duplicate_dispatch_ignores_done_waiters(self):
        network = self._create_response_network()
        connection = network.server_connection
        response = self._peer_address_response()
        first = network.create_server_response_future(
            GetPeerAddress.Response,
            fields={'username': 'peer0'}
        )
        second = network.create_server_response_future(
            GetPeerAddress.Response,
            fields={'username': 'peer0'}
        )

        await network.on_message_received(response, connection)

        assert first.result() == (connection, response)
        assert second.result() == (connection, response)
        assert first in network._expected_response_futures
        assert second in network._expected_response_futures

        await network.on_message_received(response, connection)

    @pytest.mark.asyncio
    async def test_get_peer_address_immediate_response_during_send(self):
        network = self._create_response_network()
        connection = network.server_connection
        response = self._peer_address_response()

        async def respond(message):
            await network.on_message_received(response, connection)

        connection.send_message = AsyncMock(side_effect=respond)

        async with asyncio.timeout(1):
            result = await network._get_peer_address('peer0')

        assert result == ('127.0.0.1', 2234, None)
        assert network._expected_response_futures == []

    @pytest.mark.asyncio
    async def test_get_peer_address_timeout_cleans_up(self, monkeypatch):
        monkeypatch.setattr(
            'aioslsk.network.network.PEER_ADDRESS_TIMEOUT',
            0,
            raising=False
        )
        network = self._create_response_network()
        network.server_connection.send_message = AsyncMock()

        with pytest.raises(PeerConnectionError, match='peer0') as exc_info:
            async with asyncio.timeout(1):
                await network._get_peer_address('peer0')

        assert isinstance(exc_info.value.__cause__, TimeoutError)
        assert network._expected_response_futures == []

    @pytest.mark.asyncio
    async def test_get_peer_address_cancellation_cleans_up(self):
        network = self._create_response_network()
        connection = network.server_connection
        send_started = asyncio.Event()
        block_send = asyncio.Event()

        async def send(message):
            send_started.set()
            await block_send.wait()

        connection.send_message = AsyncMock(side_effect=send)
        task = asyncio.create_task(network._get_peer_address('peer0'))

        async with asyncio.timeout(1):
            await send_started.wait()

        try:
            assert len(network._expected_response_futures) == 1
            waiter = network._expected_response_futures[0]
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert waiter.cancelled()
        assert network._expected_response_futures == []

    @pytest.mark.parametrize(
        'error',
        [ConnectionWriteError('send failed'), TimeoutError('send failed')]
    )
    @pytest.mark.asyncio
    async def test_get_peer_address_send_error_cleans_up(self, error: Exception):
        network = self._create_response_network()
        network.server_connection.send_message = AsyncMock(side_effect=error)

        with pytest.raises(type(error)) as exc_info:
            await network._get_peer_address('peer0')

        assert exc_info.value is error
        assert network._expected_response_futures == []


class TestConnectAdmissionIntegration:

    def _create_network(self, **peer_settings) -> Network:
        settings = Settings(**DEFAULT_SETTINGS)
        for key, value in peer_settings.items():
            setattr(settings.network.peer, key, value)
        network = Network(settings, EventBus())
        network.server_connection = Mock()
        network.server_connection.send_message = AsyncMock()
        return network

    def _connect_to_peer(self, ticket: int, typ: str = 'P'):
        from aioslsk.protocol.messages import ConnectToPeer
        return ConnectToPeer.Response(
            username=f'peer{ticket}', typ=typ, ip='1.2.3.4', port=1234,
            ticket=ticket, privileged=False, obfuscated_port_amount=0,
            obfuscated_port=0
        )

    @pytest.mark.parametrize(
        'typ,requested_by_peer,expected',
        [
            ('P', False, 0),
            ('F', False, 0),
            ('D', False, 0),
            ('F', True, 0),
            ('D', True, 1),
            ('P', True, 2),
        ]
    )
    def test_connectPriority(self, typ: str, requested_by_peer: bool, expected: int):
        assert Network._connect_priority(typ, requested_by_peer) == expected

    def test_settingsConfigureAdmission(self):
        network = self._create_network(
            max_concurrent_connects=3,
            max_connects_per_second=4,
            max_queued_connect_requests=5,
        )
        assert network.connect_admission.max_concurrent == 3
        assert network.connect_admission.rate == 4
        assert network.connect_admission.max_queued_low == 5

    @pytest.mark.asyncio
    async def test_handleConnectToPeer_boundsConcurrentConnects(self, monkeypatch):
        from aioslsk.network.connection import PeerConnection

        network = self._create_network(
            max_concurrent_connects=2,
            max_connects_per_second=0,
            max_queued_connect_requests=0,
            connect_request_max_wait=0,
        )
        in_flight = 0
        peak = 0
        gate = asyncio.Event()

        async def fake_connect(self, timeout=None):
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await gate.wait()
            in_flight -= 1

        monkeypatch.setattr(PeerConnection, 'connect', fake_connect)
        monkeypatch.setattr(PeerConnection, 'send_message', AsyncMock())

        tasks = [
            asyncio.create_task(network._handle_connect_to_peer(self._connect_to_peer(idx)))
            for idx in range(6)
        ]
        for _ in range(10):
            await asyncio.sleep(0)

        assert peak == 2
        # Queued requests have not created connections yet
        assert len(network.peer_connections) == 2

        gate.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 1)
        assert peak == 2
        assert network.connect_admission.stats.active == 0
        assert network.connect_admission.stats.admitted == 6

    @pytest.mark.asyncio
    async def test_handleConnectToPeer_queueFull_sendsCannotConnect(self, monkeypatch):
        from aioslsk.exceptions import ConnectionAdmissionError
        from aioslsk.network.connection import PeerConnection
        from aioslsk.protocol.messages import CannotConnect

        network = self._create_network(
            max_concurrent_connects=1,
            max_connects_per_second=0,
            max_queued_connect_requests=1,
        )
        gate = asyncio.Event()

        async def fake_connect(self, timeout=None):
            await gate.wait()

        monkeypatch.setattr(PeerConnection, 'connect', fake_connect)
        monkeypatch.setattr(PeerConnection, 'send_message', AsyncMock())

        tasks = [
            asyncio.create_task(network._handle_connect_to_peer(self._connect_to_peer(idx)))
            for idx in range(2)
        ]
        for _ in range(5):
            await asyncio.sleep(0)

        with pytest.raises(ConnectionAdmissionError):
            await network._handle_connect_to_peer(self._connect_to_peer(99))

        network.server_connection.send_message.assert_awaited_once_with(
            CannotConnect.Request(ticket=99, username='peer99'))
        assert len(network.peer_connections) == 1

        # File connections are queued, not refused
        file_task = asyncio.create_task(
            network._handle_connect_to_peer(self._connect_to_peer(100, typ='F')))
        for _ in range(5):
            await asyncio.sleep(0)
        assert not file_task.done()

        gate.set()
        await asyncio.wait_for(asyncio.gather(*tasks, file_task), 1)

    @pytest.mark.asyncio
    async def test_handleConnectToPeer_connectFailure_releasesSlot(self, monkeypatch):
        from aioslsk.network.connection import PeerConnection

        network = self._create_network(max_concurrent_connects=1)

        async def fake_connect(self, timeout=None):
            raise ConnectionFailedError('boom')

        monkeypatch.setattr(PeerConnection, 'connect', fake_connect)

        with pytest.raises(PeerConnectionError):
            await network._handle_connect_to_peer(self._connect_to_peer(1))
        assert network.connect_admission.stats.active == 0

    @pytest.mark.asyncio
    async def test_makeDirectConnection_holdsSlotOnlyDuringConnect(self, monkeypatch):
        from aioslsk.network.connection import PeerConnection

        network = self._create_network(max_concurrent_connects=1)
        observed = []

        async def fake_connect(self, timeout=None):
            observed.append(network.connect_admission.stats.active)

        async def fake_send(self, message):
            observed.append(network.connect_admission.stats.active)

        monkeypatch.setattr(PeerConnection, 'connect', fake_connect)
        monkeypatch.setattr(PeerConnection, 'send_message', fake_send)

        await network._make_direct_connection(1, 'peer1', 'P', ip='1.2.3.4', port=1234)
        assert observed == [1, 0]


class TestOnPeerAcceptedPierceFirewall:
    """Regression tests for the pierce firewall ticket race (Bugsink VOLIERE-1).

    ``on_peer_accepted`` looks the ticket up in ``_expected_connection_futures``,
    awaits the event bus and only then calls ``set_result``. The future can be
    settled in between (race loser, timeout, caller cancellation) while the
    ticket is still registered, because the done callback that removes it is
    deferred via ``loop.call_soon()``. ``set_result`` on a settled future raises
    ``InvalidStateError``; the connection must be disconnected instead.
    """

    def _create_network(self) -> Network:
        network = Network(Settings(**DEFAULT_SETTINGS), EventBus())
        network.server_connection = Mock()
        return network

    def _make_pierce_connection(self, ticket: int) -> Mock:
        connection = Mock()
        connection.hostname = "10.0.0.1"
        connection.port = 2234
        connection.receive_message_object = AsyncMock(
            return_value=PeerPierceFirewall.Request(ticket=ticket))
        connection.disconnect = AsyncMock()
        return connection

    @pytest.mark.asyncio
    async def test_settled_future_at_lookup_disconnects_without_raising(self):
        network = self._create_network()
        ticket = 12345
        future = PeerFuture(ticket, username="peer0", typ="P")
        future.cancel()
        # No done callback attached: the ticket stays registered even though
        # the future is already settled.
        network._expected_connection_futures[ticket] = future
        connection = self._make_pierce_connection(ticket)

        await network.on_peer_accepted(connection)

        connection.disconnect.assert_awaited_once_with(CloseReason.REQUESTED)

    @pytest.mark.asyncio
    async def test_future_cancelled_during_event_emit_disconnects_without_raising(self):
        network = self._create_network()
        ticket = 12345
        future = PeerFuture(ticket, username="peer0", typ="P")
        network._expected_connection_futures[ticket] = future

        async def cancel_during_emit(event):
            # Simulates the indirect attempt losing the race (or timing out)
            # while on_peer_accepted is awaiting the event bus.
            future.cancel()

        network._event_bus.register(PeerInitializedEvent, cancel_during_emit)
        connection = self._make_pierce_connection(ticket)

        await network.on_peer_accepted(connection)

        assert future.cancelled()
        connection.disconnect.assert_awaited_once_with(CloseReason.REQUESTED)

    @pytest.mark.asyncio
    async def test_pending_future_still_receives_the_connection(self):
        network = self._create_network()
        ticket = 12345
        future = PeerFuture(ticket, username="peer0", typ="P")
        network._expected_connection_futures[ticket] = future
        connection = self._make_pierce_connection(ticket)

        await network.on_peer_accepted(connection)

        assert future.result() is connection
        connection.disconnect.assert_not_awaited()
