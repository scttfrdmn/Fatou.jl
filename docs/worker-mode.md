# Worker mode

Task mode (`cloud_pmap`) sends a function and a chunk of items to each
Fargate task through S3. Worker mode instead starts Fargate tasks as Julia
`Distributed` worker processes attached to your session, in the role of
`addprocs`. Workers added this way are meant to serve `pmap`, `@distributed`,
`@spawnat` and other `Distributed` code like any other worker.

!!! warning
    No test in this repository starts a cloud worker. The unit tests check the
    `CloudManager` fields and that `@cloud` expands to a `try`/`finally`. In
    the source, `launch` passes the image URI as the `taskDefinition` of
    `RunTask` without registering a task definition, sends
    `BURST_CLIENT_PORT=0`, and returns `WorkerConfig` entries with no host or
    port, while `worker.jl` calls `Distributed.start_worker(host, port)`.
    Check worker mode against your own AWS account before relying on it.

## `addcloudprocs`

```julia
using Fatou, Distributed

pids = addcloudprocs(20, cpu=2, memory="8GB")   # Vector{Int} of worker IDs

results = pmap(x -> x^2, 1:1000)
total   = @distributed (+) for x in 1:1000
    x^2
end
fut     = @spawnat pids[1] sum(rand(1000))

rmprocs(pids)
```

Defaults are `cpu=2`, `memory="4GB"`, `backend=:fargate`, `spot=false`,
`region=nothing` and `timeout=300`. Full signature:
[`addcloudprocs`](api.md#addcloudprocs).

There is no `max_cost` check in worker mode. `addcloudprocs` prints the
`Starting burst cluster` and `Estimated cost` lines and then starts the
workers. Remove them with `rmprocs(pids)` when you are done.

## `@cloud`

`@cloud` wraps a block in `addcloudprocs` and `rmprocs`, with the removal in a
`finally` clause so it runs even if the block throws:

```julia
using Fatou, Distributed

results = @cloud workers=20 cpu=4 memory="16GB" begin
    pmap(x -> x^2, 1:1000)
end
```

| Key | Default |
|---|---|
| `workers` | `10` |
| `cpu` | `1` |
| `memory` | `"2GB"` |
| `backend` | `:fargate` |
| `spot` | `false` |

Other keys are ignored. The `cpu` and `memory` defaults differ from those of
`addcloudprocs` (`2` and `"4GB"`) because the macro passes its own. Key values
are spliced into the expansion without `esc`, so they are resolved in the
`Fatou` module rather than in your code: pass literals such as `workers=20`,
not variables.

## What `addcloudprocs` does

1. Loads the config (`~/.burst/config.json` or `BURST_CONFIG_PATH`) and
   applies `region` if given.
2. Calls `ensure_image`, the same image lookup and build as task mode.
3. Generates a session ID (`jl-{yyyymmdd}-{8 hex}`).
4. Gets the client's public IP address from `https://checkip.amazonaws.com/`.
5. Builds a `CloudManager` and calls `addprocs(manager; timeout=timeout)`.
   `CloudManager`'s `launch` does not read `timeout`.
6. `launch` calls ECS `RunTask` once per worker, with these container
   environment variables:

| Variable | Value |
|---|---|
| `BURST_MODE` | `worker` |
| `BURST_SESSION_ID` | the session ID |
| `BURST_TASK_ID` | `worker-0001`, `worker-0002`, ... |
| `BURST_S3_BUCKET` | `s3_bucket` from the config |
| `BURST_REGION` | the region |
| `BURST_CLIENT_HOST` | the client's public IP |
| `BURST_CLIENT_PORT` | the client port (`0` in the current source) |
| `BURST_CLUSTER_COOKIE` | the client's `Distributed.cluster_cookie()` |

On the worker, `worker.jl` sees `BURST_MODE=worker`, sets the cluster cookie
and calls `Distributed.start_worker` with the client host and port.

`CloudManager`'s `manage` does nothing on `:register`, `:interrupt` or
`:finalize`; the source relies on each ECS task ending when its Julia worker
process exits. `spot` is stored on the `CloudManager` but not used in the
`RunTask` call.
