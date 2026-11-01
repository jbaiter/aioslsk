# Early search-reply admission

Branch: `feature/search-reply-admission`, rebased onto the cleaned local `sqlite`
at `bcfad5d` (initially created from `af2d43a`). The implementation is in the
isolated worktree `/home/jojo/src/aioslsk-search-reply-admission`. The rebase does
not switch or modify the original SQLite checkout or Voliere's dependency path.

## Contract

`SearchManager` installs a per-runtime admission predicate on `Network`. Before
normal decoding of an established peer's `PeerSearchReply`, the connection probes
the compressed username-length/username/ticket prefix. Unknown, removed, expired
or stopped tickets raise `SearchReplyRejected`; the reader closes the peer
connection normally without publishing a partial message or result event.

Header probing limits both compressed input chunks and intermediate output to
4 KiB. It does not allocate a buffer from the peer-supplied username length or
copy the entire compressed body into zlib's `unconsumed_tail`. It supports empty,
Unicode and long usernames; it is not a general packet/decompression quota.
Accepted messages still use the existing full decoder and retain attributes,
locked files and exact order. Standalone `Network` objects without a manager
keep their unfiltered behavior, as do standalone protocol decode calls.

```python
request = await client.searches.search('query')
# A consumer may later reach its own result or memory budget:
client.searches.stop_receiving_results(request)  # request or integer ticket
assert not client.searches.accepts_results(request.ticket)
# Snapshot remains available until normal expiry or explicit removal.
print(request.results)
```

No automatic file/byte cap or truncation UI is added here. Those remain consumer
policy. Setting `store_results=False` still accepts and emits live results.

Registration precedes the first awaited send so a fast peer cannot be rejected
before its request exists. Failed/cancelled sends remove admission. Manual
removal cancels the request timer; stale timeout callbacks do not remove a newer
request. Session destruction and manager shutdown stop acceptance for retained
requests. Shutdown also cancels their timers. Already-decoded replies are
rechecked at the search handler in case admission changed between listeners.

## Measurements

Run from this worktree with the existing aioslsk environment activated:

```sh
PYTHONPATH=src python scripts/benchmark_search_reply_admission.py --repeat 5
PYTHONPATH=src python -m pytest tests/unit -q
PYTHONPATH=src python -m pytest tests/e2e/test_e2e_search.py \
  tests/e2e/test_e2e_search_admission.py tests/e2e/test_e2e_peer.py -q
```

Initial measurements before the rebase: local Python 3.12.12, 120 peers × 250
files, two attributes/file, identical compressed packets, five repetitions.
These timings were not remeasured after rebasing:

| Decode path | Median CPU wall time | Files decoded |
|---|---:|---:|
| Unfiltered | 250.325 ms | 30,000 |
| Admission accepted | 256.701 ms | 30,000 |
| Admission rejected | 1.802 ms | 0 |

Admitted packets pay an extra header probe (~2.5% in this run); rejected packets
skip all file construction. These are local parser measurements, not production
HTTP p95/p99 or an overall memory guarantee. The complete compressed packet is
still received and, if needed, de-obfuscated before the probe. Accepted large
replies remain synchronous, full-body work.

## Validation

- After rebasing, 994 unit tests passed, including 31 admission tests, with
  `RuntimeWarning` and pytest unraisable-exception warnings treated as errors.
- 22 selected e2e tests passed, with both memory and SQLite shares backends.
  New socket-level tests deliver one normal reply, then cap/remove its ticket
  and assert the next reply closes without invoking the body decoder.
- 211 Voliere unit tests passed with `PYTHONPATH` selecting this worktree;
  its configured local dependency was not repointed.
- Flake8 on changed Python files and `git diff --check` passed.
- The unawaited-coroutine warnings from the original baseline are resolved by
  the inherited SQLite coroutine-cleanup commit; the rebased unit run had no warnings.
- Tests ran in temporary windows in the existing tmux session; those windows
  exited after completion. The Poetry launcher has a missing interpreter on
  this host, so validation used `/home/jojo/src/aioslsk/.venv/bin/python` instead.

No real-Soulseek-network or browser validation, live-service restart, dependency
installation, process isolation, snapshot pagination or result-cap policy was
performed as part of this patch.
