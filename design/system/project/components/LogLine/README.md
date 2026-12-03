One log entry per row: a level bar, the timestamp, the level, the line and (optionally) its labels; the core of every Parkana screen.

- Provide: rows inside `pk-logs`, each `pk-log pk-log--<level>` with `pk-log__bar`, `pk-log__ts` (UTC, milliseconds), `pk-log__lvl`, `pk-log__msg` and an optional `pk-log__labels` line.
- Matches of a line filter are wrapped in `<mark>` (lime fill, ink text).
- Everything is mono (`code` at 13 px). Long lines wrap; never truncate a log line without a way to expand it.
