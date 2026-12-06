# API reference

`using Fatou` exports `cloud_pmap`, `run!`, `addcloudprocs`, `@cloud`,
`attach`, `status`, `collect!`, `cleanup!`, `SessionStatus`,
`DetachedSession`, the error types, `FARGATE_VCPU_PER_HOUR`,
`FARGATE_GB_PER_HOUR`, `print_start`, `print_cost_estimate`,
`print_actual_cost` and `VERSION`. Names marked `Fatou.` below are not
exported; use them qualified or import them with `using Fatou: name`.

## `cloud_pmap(f, items; workers=10, cpu=1, memory="2GB", backend=:fargate, spot=false, max_cost=nothing, cost_alert=nothing, timeout=nothing, region=nothing, arch="amd64", on_error=nothing)` {#cloud_pmap}

Applies `f` to every element of `items` on ECS tasks and returns the results.
The counterpart of `pmap(f, items)`. It loads the config, calls
[`ensure_image`](#ensure_image), builds a [`Session`](#session) and calls
[`run!`](#run).

| Parameter | Type | Default | Meaning |
|---|---|---|---|
| `f` | `Function` | required | Called as `f(item)` on the worker |
| `items` | any collection | required | Inputs; `collect(items)` must return a `Vector` |
| `workers` | `Int` | `10` | Maximum number of ECS tasks, one per chunk. Capped at `length(items)` and at `floor(fargate_quota_vcpu / cpu)` |
| `cpu` | `Int` | `1` | vCPUs per task; the task definition gets `cpu * 1024` CPU units |
| `memory` | `String` | `"2GB"` | Memory per task. `"GB"` values are rounded to whole GB, `"MB"` values rounded up to whole GB (at least 1), a bare number is GB; case-insensitive |
| `backend` | `Symbol` | `:fargate` | ECS launch type, sent as `uppercase(string(backend))`. The task definition is always registered with `requiresCompatibilities = ["FARGATE"]` |
| `spot` | `Bool` | `false` | Written to the manifest; not used in the `RunTask` call |
| `max_cost` | `Union{Float64, Nothing}` | `nothing` | USD. Throws `BurstCostLimitError` if one hour of `workers` tasks at this size would cost more |
| `cost_alert` | `Union{Float64, Nothing}` | `nothing` | USD per hour. Prints a warning if the estimated hourly rate is higher; does not stop the run |
| `timeout` | `Union{Int, Nothing}` | `nothing` | Seconds, counted from just before the manifest is written, until `BurstTimeoutError` |
| `region` | `Union{String, Nothing}` | `nothing` | Overrides `region` from the config file |
| `arch` | `String` | `"amd64"` | `"arm64"` registers the task definition with `cpuArchitecture = "ARM64"` (Graviton); anything else gives `"X86_64"` |
| `on_error` | callable or `nothing` | `nothing` | Tolerant mode: called once per failed chunk with an `ErrorException`; its return value replaces that chunk. When set, `BurstPartialError` is not thrown |

The keyword defaults are fixed in the signature. `default_workers`,
`default_cpu`, `default_memory_gb`, `max_cost_per_job`,
`cost_alert_threshold`, `backend` and `spot` in the config file are not used.

`ensure_image` does not pass `--arch` to `burst-core image build`, which builds
`amd64` by default. With `arch="arm64"`, the image in ECR must already be an
`arm64` image.

**Returns** a `Vector`: the per-chunk result vectors concatenated in chunk
order, which is input order. `cloud_pmap(f, [])` returns `[]`; an empty input
makes no S3 or ECS calls in `run!`, but `ensure_image` still runs first.

!!! warning
    When every chunk succeeds, `run!` deletes the session's `.task`,
    `.result`, `.status` and `.error` objects before it downloads the
    `.result` objects. A download that finds nothing yields `[]` for that
    chunk. When a chunk fails, the results are downloaded during polling,
    before any deletion, so `BurstPartialError.results` and `on_error` results
    are not affected.

**Throws**

- `BurstCostLimitError`: `max_cost` is set and the one-hour estimate is above
  it. Raised before any S3 or ECS call, but after `ensure_image`.
- `BurstPartialError`: at least one chunk failed and `on_error` is `nothing`.
  The task files are left in S3.
- `BurstTimeoutError`: `timeout` passed before every chunk finished. ECS tasks
  and task files are left in place; see [Detached sessions](detached-sessions.md).
- `TypeError`: a keyword of the wrong type, such as `max_cost=5` or
  `timeout=30.0`.
- `ProcessFailedException`: `burst-core image build` exited non-zero.
- `IOError`: `burst-core` is not on `PATH` when an image has to be built.
- Errors from AWS.jl S3 and ECS calls are not caught.

```julia
results = cloud_pmap(x -> x^2, 1:1000, workers=50)
results = cloud_pmap(f, items; on_error = e -> missing)
```

## `run!(session::Session, items::Vector, fn::Function, image_uri::String; on_error=nothing)` {#run}

Runs one session: cost check, quota cap, manifest, task upload, task launch,
polling and result collection. `cloud_pmap` is a wrapper around it. Note the
argument order: `items` comes before `fn`. `on_error` behaves as in
`cloud_pmap`.

**Returns** a `Vector` of results, or `[]` without any AWS call if `items` is
empty. **Throws** the same errors as `cloud_pmap`, apart from those of
`ensure_image`.

```julia
using Fatou

cfg = Fatou.load_config()
img = Fatou.ensure_image(cfg)
s   = Fatou.Session(cfg=cfg, workers=20, cpu=2, memory_gb=4, max_cost=1.0)
results = run!(s, collect(1:100), x -> x + 1, img)
```

## `Fatou.Session(; cfg, workers=10, cpu=1, memory_gb=2, backend="fargate", spot=false, max_cost=nothing, cost_alert=nothing, timeout=nothing, arch="amd64")` {#session}

Mutable struct holding one session's settings. `cfg::Config` is required.
The other fields match the `cloud_pmap` keywords, except that `memory_gb` is
an `Int` and `backend` is a `String`.

## `Fatou.ensure_image(cfg::Config)` {#ensure_image}

Returns the ECR image URI `{ecr_base_uri}/burst-workers-julia:{env_hash}`,
building the image first if ECR does not have it.

`env_hash` is the first 16 hex characters of the SHA-256 of the active
project's `Manifest.toml`; without a `Manifest.toml` it is the full SHA-256 of
the empty string. Any error from the ECR `DescribeImages` call is treated as
"image missing". To build, it writes a Dockerfile, `precompile.jl` and
`worker.jl` to a temporary directory and runs
`burst-core image build --lang julia --env-hash {env_hash} --build-dir {dir}`.

**Throws** `ProcessFailedException` if that command fails, or `IOError` if
`burst-core` is not on `PATH`.

## `addcloudprocs(n::Int; cpu=2, memory="4GB", backend=:fargate, spot=false, region=nothing, timeout=300)` {#addcloudprocs}

Starts `n` ECS tasks as Julia `Distributed` workers and returns their process
IDs as a `Vector{Int}`. See [Worker mode](worker-mode.md), including its
warning.

| Parameter | Type | Default | Meaning |
|---|---|---|---|
| `n` | `Int` | required | Number of workers, one `RunTask` call each |
| `cpu` | `Int` | `2` | vCPUs per worker; used for the cost estimate line |
| `memory` | `String` | `"4GB"` | Memory per worker, parsed as in `cloud_pmap`; used for the cost estimate line |
| `backend` | `Symbol` | `:fargate` | ECS launch type, `uppercase(string(backend))` |
| `spot` | `Bool` | `false` | Stored on the `CloudManager`; not used in the `RunTask` call |
| `region` | `Union{String, Nothing}` | `nothing` | Overrides `region` from the config file |
| `timeout` | `Int` | `300` | Passed to `addprocs` as a keyword; `CloudManager`'s `launch` does not read it |

No `max_cost` check is made. **Throws** errors from `ensure_image`, from the
HTTP request to `https://checkip.amazonaws.com/`, and from `RunTask`.

## `@cloud workers=10 cpu=1 memory="2GB" backend=:fargate spot=false begin ... end` {#cloud}

Calls `addcloudprocs(workers; cpu, memory, backend, spot)`, evaluates the
block, and calls `rmprocs` on the new workers in a `finally` clause. Returns
the block's value. All keys are optional; the defaults are shown in the
heading, and other keys are ignored. Key values are not escaped, so pass
literals. With no arguments it raises
`error("@cloud requires at least a begin...end block")`.

## `Fatou.CloudManager` {#cloudmanager}

`struct CloudManager <: ClusterManager` with the fields `session_id`,
`workers_actual`, `cpu`, `memory_gb`, `backend::Symbol`, `spot`, `region`,
`cfg::Config`, `image_uri`, `client_host` and `client_port`. It implements
`launch` and `manage` for `addprocs`. `addcloudprocs` constructs it; you do
not need to.

## `attach(session_id::String; cfg=nothing)` {#attach}

Returns `DetachedSession(session_id, cfg)`. With `cfg=nothing` it calls
`load_config()`. Makes no AWS call and does not check that the session exists.

## `status(ds::DetachedSession)` {#status}

Reads `sessions/{id}/manifest.json` and returns a [`SessionStatus`](#sessionstatus).
**Throws** `BurstError` if the manifest is missing. Fatou.jl does not update
the manifest after writing it, so the values are those from the start of the
session.

## `collect!(ds::DetachedSession; timeout=nothing)` {#collect}

Polls the session's `.status` objects every 2 seconds until every chunk is
done or failed, then downloads and concatenates the results. `timeout` is
`Union{Int, Nothing}`, in seconds. **Returns** a `Vector`. **Throws**
`BurstPartialError` if a chunk failed, `BurstTimeoutError` on timeout, and
`BurstError` if the manifest is missing. Deletes nothing.

## `cleanup!(ds::DetachedSession)` {#cleanup}

Deletes every object under `sessions/{id}/`, including the manifest. Returns
`nothing`. Does not stop ECS tasks.

## `SessionStatus` {#sessionstatus}

| Field | Type | Meaning |
|---|---|---|
| `session_id` | `String` | Session ID |
| `status` | `String` | `"initializing"`, `"running"`, `"complete"`, `"failed"` or `"partial"` |
| `tasks_total` | `Int` | Number of chunks |
| `tasks_complete` | `Int` | Chunks done |
| `tasks_failed` | `Int` | Chunks failed |
| `workers_active` | `Int` | Running workers |
| `elapsed_seconds` | `Float64` | Seconds since start |
| `cost_actual` | `Float64` | USD so far |
| `cost_estimate_per_hour` | `Float64` | USD per hour |

`status(ds)` fills it from the manifest. The `status` inside a
`BurstTimeoutError` is built by the poller with `status = "running"`, the
chunk count as `tasks_total`, the elapsed time and the hourly estimate, and
zero for the other counts and `cost_actual`.

## `DetachedSession` {#detachedsession}

`struct DetachedSession` with `session_id::String` and `cfg::Config`. Create
it with [`attach`](#attach).

## `Fatou.Config` {#config}

`Base.@kwdef` struct mirroring `~/.burst/config.json`:

| Field | Type | Default |
|---|---|---|
| `region` | `String` | `"us-east-1"` |
| `s3_bucket` | `String` | `""` |
| `ecs_cluster` | `String` | `"burst-cluster"` |
| `ecr_base_uri` | `String` | `""` |
| `execution_role_arn` | `String` | `""` |
| `task_role_arn` | `String` | `""` |
| `default_cpu` | `Int` | `1` |
| `default_memory_gb` | `Int` | `2` |
| `default_workers` | `Int` | `10` |
| `max_cost_per_job` | `Float64` | `0.0` |
| `cost_alert_threshold` | `Float64` | `0.0` |
| `backend` | `String` | `"fargate"` |
| `spot` | `Bool` | `false` |
| `fargate_quota_vcpu` | `Float64` | `256.0` |

`Config(base::Config; kwargs...)` copies `base` with the given fields
replaced, for example `Config(cfg; region="eu-west-1")`.

## `Fatou.load_config()` {#load_config}

Reads the file at `BURST_CONFIG_PATH`, or `~/.burst/config.json` if that
variable is unset or empty, and returns a `Config`. Missing keys take the
defaults above. If the file does not exist it returns `Config()` without an
error.

## `Fatou.save_config(cfg::Config)` {#save_config}

Writes `cfg` as JSON to the same path, creating the directory if needed, and
sets the file mode to `0o600`.

## `Fatou.validate_config(cfg::Config)` {#validate_config}

**Throws** `BurstSetupError` (step `"config"`, remediation
`"Run 'burst-core setup' to configure the burst environment"`) if
`s3_bucket`, `ecr_base_uri`, `execution_role_arn` or `task_role_arn` is empty.
No other Fatou.jl function calls it.

## `FARGATE_VCPU_PER_HOUR`, `FARGATE_GB_PER_HOUR` {#fargate-rates}

`0.04048` USD per vCPU-hour and `0.004445` USD per GB-hour. All estimates use
these two constants.

## `Fatou.estimate_cost_per_hour(cpu, memory_gb, workers)` {#estimate_cost_per_hour}

Returns `workers * (cpu * FARGATE_VCPU_PER_HOUR + memory_gb * FARGATE_GB_PER_HOUR)`
as a `Float64`, in USD per hour.

## `Fatou.estimate_cost(cpu, memory_gb, workers, hours)` {#estimate_cost}

Returns `estimate_cost_per_hour(cpu, memory_gb, workers) * hours`, in USD.

## `print_start(workers::Int)`, `print_cost_estimate(rate::Float64)`, `print_actual_cost(cost::Float64)` {#print}

Print these lines to `stderr`, with amounts rounded to 4 decimal places:

- `Starting burst cluster with N workers`
- `Estimated cost: ~$X/hour`
- `Actual cost: $X`

Fatou.jl calls them itself; they are exported for reuse.

## `Fatou.VERSION` {#version}

The string `"0.1.0"`. It is exported, but the name collides with
`Base.VERSION`, so refer to it as `Fatou.VERSION`.

## Error types {#errors}

Every error type is a subtype of `Exception` and defines `Base.showerror`. The
names and fields match the burst-core error types; `BurstError` is an extra,
general-purpose type.

| Type | burst-core counterpart | Raised by |
|---|---|---|
| `BurstError` | none | `status`, `collect!` (missing manifest); also the per-chunk entries of `BurstPartialError.errors` |
| `BurstPartialError` | `BurstPartialError` | `cloud_pmap`, `run!` (without `on_error`), `collect!` |
| `BurstQuotaError` | `BurstQuotaError` | nothing; the quota cap prints a warning and lowers the worker count |
| `BurstCostLimitError` | `BurstCostLimitError` | `cloud_pmap`, `run!` |
| `BurstTimeoutError` | `BurstTimeoutError` | `cloud_pmap`, `run!`, `collect!` |
| `BurstSetupError` | `BurstSetupError` | `validate_config` |

## `BurstError(message::String)` {#bursterror}

Shown as `BurstError: {message}`. In `BurstPartialError.errors`, `message` is
the text of the chunk's `.error` object (the worker's `showerror` output with
backtrace), or `"unknown error"` if there is none.

## `BurstPartialError(results::Vector, errors::Vector)` {#burstpartialerror}

| Field | Meaning |
|---|---|
| `results` | One entry per chunk: the chunk's result `Vector`, or `nothing` |
| `errors` | One entry per chunk: a `BurstError`, or `nothing` |
| `failed_count` | Count of non-`nothing` entries in `errors` |
| `success_count` | Count of non-`nothing` entries in `results` |

The two-argument constructor computes the counts; the four-argument form sets
them directly. Shown as `BurstPartialError: {failed} of {failed + success} tasks failed`.

## `BurstQuotaError(requested_workers::Int, actual_workers::Int, quota_name::String, quota_value::Float64)` {#burstquotaerror}

Shown as
`BurstQuotaError: requested {requested} workers but quota {name} allows {value} (using {actual})`.
Defined for the shared contract; no Fatou.jl function throws it.

## `BurstCostLimitError(limit, estimated_cost, partial_results=[])` {#burstcostlimiterror}

Fields `limit::Float64`, `estimated_cost::Float64` (the one-hour estimate) and
`partial_results::Vector`. When Fatou.jl throws it, `partial_results` is `[]`,
because the check runs before any work starts. Shown as
`BurstCostLimitError: estimated cost ${estimate} exceeds limit ${limit}`.

## `BurstTimeoutError(session_id::String, timeout_seconds::Int, status)` {#bursttimeouterror}

`status` is the [`SessionStatus`](#sessionstatus) at the time of the timeout.
Shown as `BurstTimeoutError: session {id} timed out after {n}s`. Pass
`session_id` to [`attach`](#attach) to keep waiting.

## `BurstSetupError(step::String, cause::String, remediation::String)` {#burstsetuperror}

Shown as `BurstSetupError at {step}: {cause}` followed by
`Remediation: {remediation}` on the next line.
