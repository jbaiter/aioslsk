# Development Backlog

These are deferred proposals and historical references, not implemented features
or current performance guarantees.

## Username-aware download naming

Naming strategies currently receive the remote path but not the remote username
or transfer metadata. Consider a context object or explicit parameters that let
callers implement username-aware download naming without mutating shared strategy
chains. Define the ownership and compatibility contract before changing the API.

This preserves a former source-code TODO; no naming behavior is changed.

## Historical performance investigation

[`PERFORMANCE_HOTSPOTS.md`](../PERFORMANCE_HOTSPOTS.md) preserves an earlier
measurement report. Its source references and conclusions describe an older
working tree and require revalidation before guiding new changes. In particular,
an outgoing search-response cap must not be treated as a limit on incoming peer
replies.

See [`PERFORMANCE_REVIEW.md`](../PERFORMANCE_REVIEW.md) for later review context.
