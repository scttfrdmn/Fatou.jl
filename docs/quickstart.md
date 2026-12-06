# Quickstart

This page assumes Fatou.jl is installed, the `burst-core` CLI is on `PATH`, and
`burst-core setup` has written `~/.burst/config.json`
(see [Installation](installation.md)).

## Map a function over items

`cloud_pmap(f, items)` has the shape of `pmap(f, items)`:

```julia
using Fatou

results = cloud_pmap(x -> x^2, 1:1000, workers=50)
```

`items` can be any collection for which `collect(items)` returns a `Vector`
(a range, a `Vector`, a generator). Fatou.jl splits it into
at most `workers` chunks, and each chunk runs as one ECS Fargate task that
calls `f(item)` on every item of its chunk.

Resource and cost options are keyword arguments:

```julia
results = cloud_pmap(
    x -> x^2, 1:1000;
    workers    = 10,
    cpu        = 4,        # vCPUs per worker (Int)
    memory     = "16GB",   # memory per worker, "GB" or "MB" suffix
    max_cost   = 5.0,      # Float64: abort if one hour at this size costs more
    cost_alert = 2.0,      # Float64: warn if the hourly rate is above this
    timeout    = 300,      # Int: seconds to wait for results
)
```

The keyword types are strict. `max_cost` and `cost_alert` are
`Union{Float64, Nothing}` and `timeout` is `Union{Int, Nothing}`, so
`max_cost=5` (an `Int`) raises a `TypeError`; write `5.0`. Every keyword is
listed under [`cloud_pmap`](api.md#cloud_pmap).

## What a call does

1. `ensure_image` hashes the active project's `Manifest.toml` and looks for the
   image `burst-workers-julia:{hash}` in ECR. If it is missing, Fatou.jl prints
   that it is building a worker image with a precompiled sysimage ("This takes
   5-15 minutes for the first environment") and runs `burst-core image build`.
2. If `max_cost` is set, the cost of running all requested workers for one hour
   is compared with it, and `BurstCostLimitError` is thrown if it is higher.
3. The worker count is capped at `length(items)` and at
   `floor(fargate_quota_vcpu / cpu)` from the config file.
4. A manifest and one `.task` file per chunk are written to S3, and one ECS
   task is started per chunk.
5. Fatou.jl reads each chunk's `.status` object every 2 seconds until every
   chunk is `done` or `failed`.

The [Architecture](architecture.md) page has the S3 keys and the worker side.

## Console output

Fatou.jl prints progress to `stderr` in burst-core's shared display format.
For `cloud_pmap(f, 1:1000, workers=10)` with the default `cpu=1` and
`memory="2GB"`, the lines are:

```text
Starting burst cluster with 10 workers
Estimated cost: ~$0.4937/hour
Processing 1000 items with 10 workers
Created 10 chunks (avg 100.0 items per chunk)
Submitted 10 tasks
Progress: 0/10 tasks (<elapsed>s elapsed)
Progress: 4/10 tasks (<elapsed>s elapsed)
...

Completed in <elapsed>s
Actual cost: $<cost>
```

Each line in the real output starts with a marker symbol, omitted here. A
`Progress` line is printed on every poll. "Actual cost" is computed from the
elapsed wall-clock time and the Fargate rates in the package, not read from
AWS billing.

Two more kinds of line can appear. If the `fargate_quota_vcpu` cap lowers the
worker count (here 300 workers at `cpu=1` with `fargate_quota_vcpu` of 256):

```text
Requested 300 workers (300 vCPUs) but quota allows 256 workers (256 vCPUs)
Using 256 workers instead. Request quota increase: https://console.aws.amazon.com/servicequotas/
```

If the hourly rate is above `cost_alert`:

```text
Estimated cost exceeds alert threshold of $2.0
```

## Read results

`cloud_pmap` returns a `Vector`. The per-chunk result vectors are concatenated
in chunk order, so the results line up with the input items. See the warning
under [`cloud_pmap`](api.md#cloud_pmap) about when `run!` deletes the result
objects.

## Handle partial failures

By default, if any chunk fails, `cloud_pmap` throws `BurstPartialError`. Its
fields are per chunk, not per item:

| Field | Content |
|---|---|
| `results` | One entry per chunk: that chunk's result `Vector`, or `nothing` if it failed |
| `errors` | One entry per chunk: a `BurstError` with the worker's error text, or `nothing` |
| `failed_count` | Number of failed chunks |
| `success_count` | Number of chunks with results |

```julia
try
    results = cloud_pmap(x -> x == 500 ? error("bad item") : x, 1:1000, workers=10)
catch e
    e isa BurstPartialError || rethrow()
    println("$(e.failed_count) of $(e.failed_count + e.success_count) chunks failed")
    for (i, err) in enumerate(e.errors)
        err === nothing || println("chunk $i: ", err.message)
    end
    finished = filter(!isnothing, e.results)   # Vector of per-chunk Vectors
end
```

To get a result vector instead of an exception, pass `on_error`, as with the
stdlib `pmap`. The handler is called with an `ErrorException` holding the
worker's error text, and its return value is used as the result:

```julia
results = cloud_pmap(f, items; on_error = e -> missing)
```

`on_error` is applied once per failed chunk, and its return value replaces the
whole chunk as a single element. When chunks hold more than one item, the
returned vector is then shorter than `items`. With `workers >= length(items)`
(and the quota cap not lowering it), every chunk holds one item and the
results line up one-to-one.

## Handle timeouts

With `timeout` set, `cloud_pmap` throws `BurstTimeoutError` once that many
seconds pass without every chunk finishing. Fatou.jl does not stop the ECS
tasks or delete the task files when this happens, so the session can be
picked up again by its ID:

```julia
try
    results = cloud_pmap(f, items, workers=50, timeout=600)
catch e
    e isa BurstTimeoutError || rethrow()
    ds = attach(e.session_id)
    results = collect!(ds, timeout=3600)
    cleanup!(ds)
end
```

See [Detached sessions](detached-sessions.md) for what `attach`, `status`,
`collect!` and `cleanup!` do.

## Estimate cost before running

The estimators are not exported; import them by name:

```julia
using Fatou: estimate_cost_per_hour, estimate_cost

rate = estimate_cost_per_hour(4, 16, 50)   # cpu, memory_gb, workers -> about 11.65 USD/hour
cost = estimate_cost(4, 16, 50, 10/60)     # the same for 10 minutes -> about 1.94 USD
```

The rates are the constants `FARGATE_VCPU_PER_HOUR = 0.04048` and
`FARGATE_GB_PER_HOUR = 0.004445` (USD), with no Spot discount and no region
adjustment.
