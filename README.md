# caij — Jobs

Letter `j` (Jobs) of `corbet-ai/cai`.

A job is one durable record of requested work: it wraps one order submission
and is polled by its submitter through its lifecycle
`queued -> running -> landed | fixed | failed | cancelled`. The submitter
keeps the order it was submitted with, the attempt count so far, and the
structured failure kind when it failed.

Neighbours, by name only (never dependencies here): slots are owned by
`cais`, waiting for capacity by `caiq`, per-attempt run records by `caiu`,
and verdicts by `caie`. `caij` never takes a slot, never runs a harness, and
never writes usage lines; it only records the job above those steps.

## Library

The library provides `submit`, `transition`, and `load` / `load_one` over an
append-only JSONL journal (one full job snapshot per line, folded by job id,
last line wins). A CLI arrives in a later slice.

## Licence

`caij` is licensed under LGPL-3.0-only WITH LGPL-3.0-linking-exception. See
`LICENSE` and `LICENSES/`.
