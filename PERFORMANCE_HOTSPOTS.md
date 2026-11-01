# Historical Performance Investigation (2026-02-24)

> **Historical / partially superseded — not current branch validation.**
> These measurements and source references describe an earlier working tree;
> they have not been rerun for the current branch, and some proposed fixes have
> since been implemented. Preserve the figures as investigation notes, not as
> current bottleneck rankings or performance guarantees. See
> `PERFORMANCE_REVIEW.md` for later review context and
> `docs/DEVELOPMENT_BACKLOG.md` for the deferred naming proposal.
>
> **Search-limit correction:** the outgoing response cap does not bound incoming
> peer replies. The original conclusion that incoming parsing is harmless because
> of that cap is not justified. Large accepted replies and bursts can still block
> an event loop; admission and receive-side resource limits must be evaluated
> separately.

Written 2026-02-24 for the parallel session working in this repo.

**Status:** analysis only — no source files were modified to produce this document. All
benchmarks lived in `/tmp` and have been cleaned up; repro snippets are inline below.

**Machine:** AMD Ryzen 7 PRO 6850U (16 threads), Python 3.12.12, Linux, repo `.venv`,
existing `.bench/` datasets. Microbenchmarks on this box vary up to ~2x run-to-run
(frequency scaling / noisy neighbours), so treat absolute numbers as ±2x, the *ratios*
as the signal.

---

## TL;DR ranking

| # | Hotspot | Location | Measured cost | Nature | Fixable without a rewrite? |
|---|---|---|---|---|---|
| 1 | Tag extraction (`mutagen`) — GIL-bound, single-core on SQLite backend | `shares/manager.py:191` + `:618` | **1,684 files/s** (mp3) → ~50 min floor for 5M real audio files | pure-Python CPU, GIL | Only via **processes** or native code |
| 2 | Per-file `asyncio.to_thread(os.stat, ...)` | `shares/manager.py:87-90` | **16.5k files/s** vs 175k batched → ~300 s wasted on 5M | thread-dispatch overhead | **Yes — trivial, ~10x on this stage** |
| 3 | Rate limiter 128-byte chunk granularity | `network/rate_limiter.py:76` | 104k `take_tokens()` awaits/s at 10 MB/s | interpreter overhead per chunk | **Yes — one constant** |
| 4 | Broad search query on 5M files | `shares/index/sqlite.py:764-801` | **305 ms** per broad query | SQLite query plan | Yes — index/query tuning, **not** Python |
| 5 | Prebake rebuild (one-off per scan) | `shares/index/sqlite.py:882` | ~85 s tail for 5M | serialization + zlib | Marginal; already streamed |

The original report did not rank protocol deserialization, search-reply serialization
or the download/upload data path as hotspots for its fixtures. That historical
ranking must not be used to dismiss receive-side latency; see the correction above.

---

## 1. Tag extraction is the real ceiling for large libraries

`extract_attributes()` (`shares/manager.py:191`) calls `mutagen.File()` per file. mutagen is
pure Python, so parsing holds the GIL. `_scan_items_file_attributes()` (`:605-640`) submits
one `run_in_executor` job per item to `self.executor`.

```
sequential            : 2,323 files/s
threads(4)            : 2,250 files/s    <- NO speedup, GIL
threads(8)            : 2,214 files/s    <- NO speedup
processes(4)          : 6,445 files/s    <- 2.8x
processes(8)          : 5,462 files/s
```

(300 flac + 300 mp3, warm page cache, tiny 1-second files — real multi-MB files are *worse*,
since mutagen also reads more of the file.)

Implications:

- **SQLite backend disallows `ProcessPoolExecutor`** (see `SQLITE_REFACTOR.md` §8,
  `validate_executor_compatibility` in `shares/index/sqlite.py:63`). Large libraries are
  exactly the case that uses the SQLite backend. So today, big libraries get **zero
  parallelism** for the most expensive stage. A 5M-file *real music* library has a hard
  single-core floor of ~36–50 minutes here regardless of anything else.
- Re-check whether the process-pool restriction is actually still required: the scan write
  path is already batched through `aiosqlite` (`persist_scanned_items_batch`), and
  `extract_attributes` is a pure function of the path. If the restriction is about
  connection/db lifetime, an "extract in processes, write in the main process" split would
  sidestep it.
- Free-threaded Python 3.14 (already in the support matrix) would let the existing
  `ThreadPoolExecutor` path parallelize for free. Need to confirm mutagen safety there.

**Caveat that invalidates the existing benchmark:** the 5M benchmark dataset is
`file_0000_00000.bin`. `mutagen.File()` returns `None` instantly for those, so the
`scan-5m-*` numbers **do not measure this stage at all**. The synthetic dataset measures the
cheap path and skips the expensive one. Any perf decision needs a dataset of real audio
files.

## 2. Per-file `to_thread` for `os.stat`

`shares/manager.py:87-90`, driven by `iter_scanned_item_batches()` with
`SCAN_STAT_CONCURRENCY = 64` (`:53`). One `await asyncio.to_thread(os.stat, path)` **per
file**:

```
raw os.stat                    180,097 files/s
to_thread(conc=1)                9,036 files/s
to_thread(conc=16)              14,201 files/s
to_thread(conc=64)              16,493 files/s   <- production path
to_thread(conc=256)             14,313 files/s
to_thread batched (500/call)   174,985 files/s
```

5M files → ~300 s of pure dispatch overhead, i.e. **~37% of the 813.7 s "time to 5M"** in
`SQLITE_REFACTOR.md` §7. The per-call coroutine + semaphore + executor round-trip dominates
the actual syscall (a stat is ~5 µs; the dispatch is ~55 µs).

Fix options, cheapest first:

- Stat the whole filename batch inside one executor call:
  `await asyncio.to_thread(lambda: [os.stat(p) for p in filepaths])` (keep a try/except per
  path so one bad file doesn't kill the batch). ~10x on this stage, ~20-line diff.
- Or use `os.scandir` in the walker thread: `DirEntry.stat()` is free (no extra syscall) on
  Linux, so the stat stage mostly disappears. Bigger diff, best result.

The `stat_concurrency` knob and the `Semaphore` become pointless once batching is done —
worth keeping the signature for compatibility but noting the parameter is now vestigial.

## 3. Rate limiter chunk granularity

`network/rate_limiter.py`:

- `UnlimitedRateLimiter.MIN_BUCKET_SIZE = 8192` (`:54`) → 8 KiB chunks.
- `LimitedRateLimiter.MIN_BUCKET_SIZE = 128` (`:76`) → **128-byte chunks** whenever any
  limit is configured.

```
limit=     0 KiB/s ->  15352977.1 KiB/s achieved,  1919122 chunks/s, chunk=8192 B
limit=   100 KiB/s ->       132.6 KiB/s achieved,     1061 chunks/s, chunk= 128 B
limit=  1000 KiB/s ->      1322.0 KiB/s achieved,    10576 chunks/s, chunk= 128 B
limit= 10000 KiB/s ->     13040.3 KiB/s achieved,   104322 chunks/s, chunk= 128 B
```

Two separate findings:

1. **128 B chunks are over-precise.** At a 10 MB/s limit that's 104k `take_tokens()` +
   `receive_data()` cycles per second, each with an `asyncio.timeout` context
   (`connection.py:325-337` → `atimeout`) — roughly 0.1–0.2 of a core per 10 MB/s, before
   counting the transfer loop itself. `MIN_BUCKET_SIZE` should scale with `limit_bps`
   (e.g. `max(128, limit_bps // 64)` → ~16 ms of data per chunk) or be raised to 4–8 KiB.
   Same applies to the unlimited 8 KiB constant on very fast links (a one-line change that
   cuts transfer-loop CPU 16–32x); harmless today at Soulseek speeds.
2. **Initial burst bug:** `last_refill` is initialised to `0.0` (`:15`), so the first
   `refill()` sees `time.monotonic() - 0.0` and instantly fills the bucket to
   `limit_bps` — a full second of tokens. A 3 s measurement on a 1000 KiB/s limiter
   sustained 1322 KiB/s. Initialise to `time.monotonic()` in `__init__` (and probably on
   `copy_tokens`). This is correctness, not performance, but it was found by the same bench.

## 4. Broad search queries on 5M files (~305 ms each)

`shares/index/sqlite.py:764-880`. On `.bench/scan-5m-virtual-stream-prebake-v2.db`:

| query | result | time |
|---|---|---|
| `file_0000_00000` | 0 | 0.3 ms |
| `file_0000` | 0 | 0.9 ms |
| `sub_00_00` | 0 | 0.8 ms |
| `bin` | 100 allowed | **305 ms** |
| `file` | 100 allowed | **303 ms** |

Profiled (`cProfile`, 3 queries): **0.912 s of 0.925 s is waiting on the `aiosqlite` worker
thread** — i.e. inside SQLite. The Python post-filter (regex matchers, `SharedItem`
construction) is **4 ms/query**. So this is a query-plan problem, not an interpreter
problem, and a Rust rewrite would inherit it unchanged.

Likely cause: the CTE selects from `files_fts WHERE files_fts MATCH :q` with `LIMIT/OFFSET`
but the outer `SELECT` does `ORDER BY mf.rank` (`:801`) with no bound on how many FTS hits
get materialised/sorted before `LIMIT 200` applies. For `bin` / `file` that's an
order-of-magnitude-sized hit set. Candidates:

- Sorting inside the CTE (`SELECT rowid, rank FROM files_fts WHERE files_fts MATCH :q
  ORDER BY rank LIMIT :take`) so the sort is over the FTS result stream rather than after
  the joins.
- Confirmed with instrumentation: the paging loop ran **1 page / 200 rows / 1 ms of
  `fetchall`**, so the cost is in `execute()` (plan + scan + sort), not in paging overhead
  and not in row transfer.

Impact model: each incoming search request costs ~300 ms of SQLite time for a broad term. A
burst of 20 searches = ~6 s of queueing per shared connection. Worth noting the
`ORDER BY mf.rank` + Python post-filter combination is documented as intentional for
behaviour parity (`SQLITE_INDEX_DESIGN.md` §12), so any change here needs parity tests
against the memory backend.

## 5. Prebake rebuild — ~85 s one-off per scan, already optimised

`rebuild_prebaked_listing()` (`shares/index/sqlite.py:882`) is the "Tail" column in
`SQLITE_REFACTOR.md` §7: 107 s → 334 s → 84.6 s across the three iterations, peak RSS
4.55 GB → 750 MB. This is already streamed and is the good news story; low priority. The
remaining reported risk (transient RSS spike at final serialisation) is a memory item, not
a throughput item.

---

## Historical Non-Hotspot Assessment

The original investigation did not identify these paths as throughput bottlenecks
for its fixtures. This is not a guarantee about large incoming replies, burst
latency, or other workloads.

**Protocol (de)serialization** — `protocol/primitives.py`, `protocol/messages.py`:

```
5000-file PeerSearchReply, 634 KiB uncompressed, 24 KiB compressed:
  full deserialize : 33-59 ms  -> 6.4-11.6 us/file  (~85-150k files/s)
  parse portion    : ~99% of it (zlib.decompress is 1.15 ms, 565 MB/s)
  serialize        : 22-28 ms   -> ~4-6 us/file
```

The historical 100-file fixture cost **~1 ms** to deserialize and ~0.5 ms to build.
The original inference that the default `max_results` cap bounds incoming parsing
was incorrect: that setting limits replies sent to other users, not replies
received from them. These per-packet measurements do not establish responsiveness
under large incoming replies or bursts.

**Download/upload data path** — `connection.py:711-768` (`receive_file` / `send_file`), real
loopback socket, same loop shape as production (`take_tokens()` → `read` inside
`asyncio.timeout` → `file_handle.write`):

```
loopback download (timeout=True)  : 242.7 MB/s (1851 Mbit/s)
loopback download (timeout=False) : 283.9 MB/s (2166 Mbit/s)
```

The `asyncio.timeout` wrapper costs ~13%. Soulseek peers deliver 1–10 MB/s, so there is
~25x headroom. **No per-byte Python work to remove.** The only reason to touch this path is
the chunk-size issue in §3.

**Search result handling** — `search/manager.py:381-403`: wraps the already-parsed
`FileData` list in a `SearchResult` and emits one event. Nothing per-file.

---

## Method / how to reproduce

Each snippet assumed `.venv/bin/python` and `sys.path.insert(0, "src")`.

- Deserialize/serialize: build a `PeerSearchReply.Request` with N synthetic `FileData`
  (3 `Attribute`s each, ~75-char filenames), `time.perf_counter()` around N iterations after
  3 warmups. Note the payload is zlib-compressed by default (`compress=True`), so the
  compressed length is misleading for MB/s — use the *uncompressed* size
  (`zlib.decompress(blob[8:])`, since the layout is `[len:u32][msgid:u32][zlib...]`).
- `os.stat`: create 5,000 real empty files in `/tmp`, compare `os.stat` loop vs
  `asyncio.gather` of `asyncio.to_thread(os.stat, p)` at various semaphore widths vs one
  `to_thread` per 500-file batch. As of this writing `raw` ≈ 180k/s, `conc=64` ≈ 16.5k/s.
- mutagen: copy one real mp3 and one real flac from `tests/unit/resources/shared/` into 600
  distinct paths under `/tmp`, then `ThreadPoolExecutor` vs `ProcessPoolExecutor` vs serial.
  Warm cache inflates the numbers; a cold cache makes tag extraction look even worse.
- Query path: open a `.bench/scan-*.db` through the real `SQLiteDatabase` +
  `SQLiteShareIndex` + `Settings(credentials={"username": "x", "password": "x"})`, and
  time `await idx.query(q, username=None)`. Wrap `db.execute`/`cursor.fetchall` with timers
  to separate SQL time from Python time — this was the decisive measurement.
- Rate limiter: loop `await limiter.take_tokens()` for N seconds and measure chunks/s,
  average chunk size, and achieved bytes/s. Add `time.process_time()` for CPU.

---

## Historical Working-Tree Context

The following describes the working tree at the time of the original investigation,
not the current checkout or ownership of current changes.

- `shares/manager.py`, `network/rate_limiter.py`, `shares/index/sqlite.py` and
  `protocol/primitives.py` all currently have uncommitted changes on this working tree.
  Everything above was measured against the working tree as of this writing, not against
  `HEAD`.
- Hotspot #2 is in the code added by the streaming-scan work
  (`iter_scanned_item_batches`), so whoever owns that refactor should own the batching fix.
- Hotspot #1 (`extract_attributes`) is untouched by the SQLite work and has no owner.
- The `scan-5m-*` benchmark harness should probably grow a "real audio file" variant before
  any further perf work is justified; otherwise it will keep validating the cheap path.

## On "should this be ported to Rust"

Summary of the analysis, since it comes up: no, not now.

- 3 of the 5 hotspots (#2 dispatch, #3 chunk sizing, #4 query plan) are language-agnostic
  constants and query plans. Rust fixes none of them.
- The two paths people assume are the problem — protocol parsing and file transfer — have
  25x+ headroom.
- The one genuinely CPU-bound hotspot (#1) is a third-party pure-Python library
  (`mutagen`), addressable with a process pool or a narrow native module.
- The public API is built on mutable Python object identity (`SharedDirectory.items` is a
  live set mutated mid-query; `SearchResult.shared_items` hands out deserialized `FileData`
  objects; transfer state is shared mutably) — a port means `Arc<Mutex<_>>` throughout and
  either an API break or a large compatibility layer, against 17.9k LOC src / 14.8k LOC
  tests.
- The repo is still winning 1162 s → 1589 s → 898 s on the same hardware purely through
  algorithmic work. Exhaust that curve first.

If native code is ever justified, the narrow bet is a PyO3 module for tag reading (and
possibly prebake serialization) behind the existing Python API — a few hundred lines, no
API break. A Rust port makes sense for a seedbox-style server with a custom in-memory index
and thousands of concurrent peers, which is a different product, not this library.
