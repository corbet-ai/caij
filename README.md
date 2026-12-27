# caij — Jobs

<!-- ccid:security:begin (rendered by ccid render; do not edit by hand) -->
**Security and dependencies:** watched by Renovate (with OSV vulnerability alerts); an update is merged only when its tests pass. See the [security policy](SECURITY.md).
<!-- ccid:security:end -->

Letter `j` (Jobs) of `corbet-ai/cai`.

A job is one durable record of requested work: it wraps one order submission
and is polled by its submitter through its lifecycle
`queued -> running -> landed | fixed | failed | cancelled`. The job
keeps the order it was submitted with, the attempt count so far, and the
structured failure kind when it failed.

Neighbours, by name only (never dependencies here): slots are owned by
`cais`, waiting for capacity by `caiq`, per-attempt run records by `caiu`,
and verdicts by `caie`. `caij` never takes a slot, never runs a harness, and
never writes usage lines; it only records the job above those steps.

## Library

The library provides `submit` / `submit_guarded`, `transition_guarded`,
`bind_guarded`, and `load` / `load_one` over an
append-only JSONL journal (one full job snapshot per line, folded by job id,
last line wins). It is written and read through `cfrgl::journal` of the library
letter `cidl`: writers take turns through `<journal>.lock`, readers share it, an
append that fails leaves the journal as it was, and a last line that a writer
never finished is left out by readers and moved to `<journal>.torn` by the next
writer, both warning on standard error. A damaged whole line is an error.

## CLI

The `caij` binary exposes five subcommands over `--journal <PATH>` (default
`jobs.jsonl`). Submitting a job runs nothing; execution belongs to `cai run`,
via the root crate once it depends on `caij`.

```sh
caij --journal jobs.jsonl submit --kind generate --tier standard --id job-1
caij --journal jobs.jsonl list --state queued
caij --journal jobs.jsonl show job-1
caij --journal jobs.jsonl transition job-1 start
caij --journal jobs.jsonl bind job-1 order-42
```

Binding an order id with `bind` is allowed only while a job is `queued` or `running`; submitting still runs nothing. Failing a job (`transition <id> fail`) requires `--error-kind <KIND>`.

| Exit code | Meaning |
| --- | --- |
| `0` | Success |
| `1` | Operational failure (validation, IO, duplicate/unknown job, illegal transition) |
| `2` | CLI usage error |

## Licence

`caij` is licensed under LGPL-3.0-only WITH LGPL-3.0-linking-exception. See
`LICENSE` and `LICENSES/`.
