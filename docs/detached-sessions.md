# Detached sessions

A session's ECS tasks write their results to S3 whether or not the Julia
process that started them is still waiting. `attach(session_id)` returns a
`DetachedSession` for an existing session, and `status`, `collect!` and
`cleanup!` act on it.

```julia
using Fatou

ds = attach("jl-20260408-3f8a1b2c")
st = status(ds)                       # SessionStatus from manifest.json
results = collect!(ds, timeout=600)   # waits for every chunk, returns results
cleanup!(ds)                          # deletes everything under sessions/{id}/
```

## Getting a session ID

No Fatou.jl function starts a session without waiting for it: `cloud_pmap`
and `run!` both block until every chunk has finished. Fatou.jl also does not
print the session ID. A session is left running, with its task files in S3,
when:

- `cloud_pmap(...; timeout=N)` throws `BurstTimeoutError`. The error's
  `session_id` field holds the ID, and Fatou.jl does not stop the ECS tasks or
  delete the task files.
- The Julia process is interrupted or exits after the tasks were launched.
  The ID is then the `{id}` in the `sessions/{id}/` prefix of the bucket.

The [Quickstart](quickstart.md#handle-timeouts) shows the timeout case.

`collect!` decodes results with JLD2 or Julia's `Serialization`, so it works
only for sessions started by Fatou.jl (`jl-` IDs).

## `status(ds)`

Reads `sessions/{id}/manifest.json` and returns a `SessionStatus`. Throws
`BurstError` if the manifest does not exist.

Fatou.jl writes the manifest once, when the session starts, with
`"status": "initializing"` and zero counts. Neither the client nor
`worker.jl` updates it afterwards, so for a Fatou.jl session `status(ds)`
returns those starting values unless something else rewrites the manifest.
The manifest does not include `elapsed_seconds`, so that field is `0.0`. To
see progress, use `collect!`, which reads the per-chunk status files.

## `collect!(ds; timeout=nothing)`

Reads `chunk_count`, `cpu`, `memory_gb` and `workers_actual` from the
manifest, then polls every chunk's `.status` object every 2 seconds, printing
a `Progress` line on each poll, until every chunk is `done` or `failed`. It
then downloads the `.result` objects in parallel and returns them
concatenated in chunk order.

| Outcome | Result |
|---|---|
| Every chunk `done` | `Vector` of results |
| Any chunk `failed` | `BurstPartialError`; `collect!` has no `on_error` option |
| `timeout` seconds pass first | `BurstTimeoutError` |
| No manifest | `BurstError` |

`collect!` deletes nothing. Call `cleanup!` when you are done.

## `cleanup!(ds)`

Lists every object under `sessions/{id}/` and deletes each one, including
`manifest.json`. (After a normal `cloud_pmap` run, Fatou.jl deletes only the
`.task`, `.result`, `.status` and `.error` objects and leaves the manifest.)

Neither `collect!` nor `cleanup!` stops ECS tasks.
