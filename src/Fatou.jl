"""
    Fatou

Cloud bursting for Julia — AWS parallel map via pmap() and @distributed.

The Fatou set is the complement of the Julia set in complex dynamics.
Named after Pierre Fatou (1878–1929) — latent potential, activated on demand.

# Quick Start

```julia
using Fatou

# Drop-in replacement for pmap():
results = cloud_pmap(simulate, seeds, workers=50)

# Or use addcloudprocs() for full Julia distributed ecosystem:
pids = addcloudprocs(50)
results = pmap(simulate, seeds)
rmprocs(pids)

# @cloud macro:
results = @cloud workers=50 cpu=4 begin
    pmap(simulate, seeds)
end
```
"""
module Fatou

# Standard library
using Distributed
using Serialization
using SHA
using TOML
using Dates
using Random

# Third-party
using AWS
using AWS: @service
using ClusterManagers
using HTTP
using JLD2
using JSON3
using ProgressMeter

# AWS service clients (declared once here; all included files share this namespace)
@service S3  use_response_type = true
@service ECS use_response_type = true
@service ECR use_response_type = true
@service EC2 use_response_type = true

include("errors.jl")
include("config.jl")
include("cost.jl")
include("serialize.jl")
include("session.jl")
include("env.jl")
include("manager.jl")
include("macro.jl")

# ── Exports ───────────────────────────────────────────────────────────────────

export cloud_pmap
export addcloudprocs
export @cloud
export attach
export status
export collect!
export cleanup!
export run!

export FARGATE_VCPU_PER_HOUR
export FARGATE_GB_PER_HOUR
export print_start, print_cost_estimate, print_actual_cost

export BurstError
export BurstPartialError
export BurstQuotaError
export BurstCostLimitError
export BurstTimeoutError
export BurstSetupError

export SessionStatus
export DetachedSession

# The package version from Project.toml, written to every session manifest.
# Not named VERSION: that would shadow Base.VERSION inside the module and, if
# exported, make `VERSION` ambiguous for every `using Fatou`.
const LIBRARY_VERSION = let project = joinpath(dirname(@__DIR__), "Project.toml")
    include_dependency(project)
    VersionNumber(TOML.parsefile(project)["version"])
end

# ── cloud_pmap ────────────────────────────────────────────────────────────────

"""
    cloud_pmap(f, items; workers, cpu, memory, backend, spot,
               max_cost, cost_alert, timeout, region, arch, on_error, aws_config) -> Vector

Cloud-burst `f` over `items` using AWS ECS Fargate workers.
Drop-in replacement for `pmap(f, items)`.

# Arguments
- `f`: function to apply to each item
- `items`: collection of inputs
- `workers`: number of Fargate workers (default: config `default_workers`, 10)
- `cpu`: vCPUs per worker (default: config `default_cpu`, 1)
- `memory`: memory per worker, e.g. `"4GB"` (default: config `default_memory_gb`, 2)
- `backend`: `:fargate` or `:ec2` (default: config `backend`, `:fargate`)
- `spot`: run on Fargate Spot capacity (`FARGATE_SPOT`); tasks can be interrupted
  (default: config `spot`, `false`)
- `max_cost`: raise `BurstCostLimitError` before any AWS call if the estimated
  hourly cost exceeds this (USD) (default: config `max_cost_per_job`; 0 there means no limit)
- `cost_alert`: warn when the estimated hourly cost exceeds this (USD/hr)
  (default: config `cost_alert_threshold`; 0 there means none)
- `timeout=nothing`: timeout in seconds
- `region=nothing`: AWS region override
- `arch="amd64"`: CPU architecture (`"amd64"` or `"arm64"` for Graviton); the worker
  image is built and tagged for it
- `on_error=nothing`: handler called with the exception for each failed item; its
  return value is used as that item's result. When set, `BurstPartialError` is
  never thrown. Matches the convention of Julia's stdlib `pmap`. A chunk fails as a
  whole, so each of its items gets the chunk's error.
- `aws_config=nothing`: AWS.jl config for every AWS call; `nothing` uses
  `global_aws_config(region=...)`

Keywords left out take their value from `~/.burst/config.json` (see
`load_config`); keywords you pass override it.

Empty `items` returns `[]` without reading the config or calling AWS.

# Example
```julia
# Strict mode (default): throws BurstPartialError on any failure
results = cloud_pmap(x -> x^2, 1:1000, workers=50)

# Tolerant mode: failed items become `missing`
results = cloud_pmap(f, items; on_error = e -> missing)
```
"""
function cloud_pmap(
    f::Function,
    items;
    workers::Union{Int, Nothing} = nothing,
    cpu::Union{Int, Nothing} = nothing,
    memory::Union{String, Nothing} = nothing,
    backend::Union{Symbol, Nothing} = nothing,
    spot::Union{Bool, Nothing} = nothing,
    max_cost::Union{Real, Nothing} = nothing,
    cost_alert::Union{Real, Nothing} = nothing,
    timeout::Union{Int, Nothing} = nothing,
    region::Union{String, Nothing} = nothing,
    arch::String = "amd64",
    on_error = nothing,
    aws_config = nothing,
) :: Vector
    items = collect(items)
    isempty(items) && return []

    cfg = load_config()
    if region !== nothing
        cfg = Config(cfg; region=region)
    end

    # Config file values fill in the keywords that weren't passed. In the
    # config, 0 means "no limit" for max_cost_per_job and cost_alert_threshold.
    limit(kw, configured) = kw !== nothing ? Float64(kw) : configured > 0 ? configured : nothing
    session = Session(
        cfg       = cfg,
        workers   = something(workers, cfg.default_workers),
        cpu       = something(cpu, cfg.default_cpu),
        memory_gb = memory === nothing ? cfg.default_memory_gb : parse_memory_gb(memory),
        backend   = string(something(backend, cfg.backend)),
        spot      = something(spot, cfg.spot),
        max_cost  = limit(max_cost, cfg.max_cost_per_job),
        cost_alert = limit(cost_alert, cfg.cost_alert_threshold),
        timeout   = timeout,
        arch      = arch,
        aws_config = aws_config,
        env_hash  = capture_environment()[2],
    )
    _preflight(session)   # before the image, which may mean a long build

    image_uri = ensure_image(cfg; arch=arch, aws_config=aws_config)
    run!(session, items, f, image_uri; on_error=on_error)
end

end # module Fatou
