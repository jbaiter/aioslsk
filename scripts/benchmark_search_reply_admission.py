#!/usr/bin/env python3
"""Compare full decoding, admitted decoding and rejected-ticket header probing.

PYTHONPATH=src python scripts/benchmark_search_reply_admission.py --repeat 5
No network connection, account, database writes or running client is required.
This is a parser CPU benchmark, not an HTTP latency or capacity guarantee.
"""
import argparse
import gc
import json
import statistics
import time

from aioslsk.events import EventBus
from aioslsk.exceptions import SearchReplyRejected
from aioslsk.network.connection import PeerConnection, PeerConnectionState
from aioslsk.network.network import Network
from aioslsk.protocol.messages import PeerSearchReply
from aioslsk.protocol.primitives import Attribute, FileData
from aioslsk.settings import Settings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--peers', type=int, default=120)
    parser.add_argument('--files', type=int, default=250)
    parser.add_argument('--repeat', type=int, default=5)
    args = parser.parse_args()
    if min(args.peers, args.files, args.repeat) < 1:
        parser.error('counts must be positive')

    wire = [PeerSearchReply.Request(
        username=f'peer_{peer}', ticket=peer + 1,
        results=[FileData(0, f'Music\\Artist {peer}\\Album\\{i:05}.flac', 30_000_000,
                          '', [Attribute(0, 900), Attribute(1, 240)]) for i in range(args.files)],
        has_slots_free=True, avg_speed=1_000_000, queue_size=0,
    ).serialize() for peer in range(args.peers)]
    settings = Settings(credentials={'username': 'benchmark', 'password': 'unused'})
    network = Network(settings, EventBus())
    connection = PeerConnection('127.0.0.1', 1234, network)
    connection.connection_state = PeerConnectionState.ESTABLISHED
    report = {'fixture': vars(args), 'wire_bytes': sum(map(len, wire)), 'runs': {}}

    for name, predicate in (('unfiltered', None), ('accepted', lambda _: True), ('rejected', lambda _: False)):
        network.search_reply_filter = predicate
        durations = []
        for _ in range(args.repeat):
            decoded = rejected = 0
            gc.collect()
            start = time.perf_counter()
            for packet in wire:
                try:
                    message = connection.decode_message_data(packet)
                    decoded += len(message.results)
                except SearchReplyRejected:
                    rejected += 1
            durations.append(round((time.perf_counter() - start) * 1000, 3))
        assert decoded == (0 if name == 'rejected' else args.peers * args.files)
        assert rejected == (args.peers if name == 'rejected' else 0)
        report['runs'][name] = {
            'ms': durations, 'median_ms': statistics.median(durations),
            'decoded_files': decoded, 'rejected_replies': rejected,
        }
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
