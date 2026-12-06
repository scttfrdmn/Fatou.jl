"""
Session lifecycle management for Fatou.jl.
Implements the 7-step worker lifecycle from ARCHITECTURE.md.
Session ID format: jl-{yyyymmdd}-{random8hex}
"""

using Dates
using Random
using JSON3
using AWS

struct SessionStatus
    session_id::String
    status::String          # "initializing"|"running"|"complete"|"failed"|"partial"
    tasks_total::Int
    tasks_complete::Int
    tasks_failed::Int
    workers_active::Int
    elapsed_seconds::Float64
    cost_actual::Float64
    cost_estimate_per_hour::Float64
end

function generate_session_id() :: String
    date_str = Dates.format(now(UTC), "yyyymmdd")
    rand_hex = bytes2hex(rand(UInt8, 4))
    "jl-$(date_str)-$(rand_hex)"
end

function task_id(index::Int) :: String
    "task-" * lpad(string(index), 4, '0')
end

function chunk_items(items::AbstractVector, n::Int) :: Vector{Vector}
    isempty(items) && return Vector{Vector}()
    n_chunks = min(n, length(items))
    chunk_size = ceil(Int, length(items) / n_chunks)
    chunks = Vector{Vector}()
    i = 1
    while i <= length(items)
        push!(chunks, collect(items[i:min(i + chunk_size - 1, length(items))]))
        i += chunk_size
    end
    chunks
end

function _task_key(session_id::String, index::Int, suffix::String) :: String
    "sessions/$(session_id)/tasks/$(task_id(index)).$(suffix)"
end

function _manifest_key(session_id::String) :: String
    "sessions/$(session_id)/manifest.json"
end

function _s3_put(aws_config, bucket::String, key::String, body) :: Nothing
    body_bytes = body isa AbstractString ? Vector{UInt8}(body) : Vector{UInt8}(body)
    S3.put_object(bucket, key, Dict("body" => body_bytes); aws_config=aws_config)
    nothing
end

function _s3_get(aws_config, bucket::String, key::String) :: Union{Vector{UInt8}, Nothing}
    try
        resp = S3.get_object(bucket, key; aws_config=aws_config)
        return resp.body
    catch e
        return nothing
    end
end

function _s3_get_text(aws_config, bucket::String, key::String) :: Union{String, Nothing}
    data = _s3_get(aws_config, bucket, key)
    data === nothing && return nothing
    strip(String(data))
end

function _s3_delete_objects(aws_config, bucket::String, keys::Vector{String}) :: Nothing
    # TODO: restore batch delete_objects once substrate #318 is fixed
    # (GetObject does not 404 on delete markers after DeleteObjects)
    for key in keys
        try
            S3.delete_object(bucket, key; aws_config=aws_config)
        catch
        end
    end
    nothing
end

# ── Session ───────────────────────────────────────────────────────────────────

mutable struct Session
    cfg::Config
    workers::Int
    cpu::Int
    memory_gb::Int
    backend::String
    spot::Bool
    max_cost::Union{Float64, Nothing}
    cost_alert::Union{Float64, Nothing}
    timeout::Union{Int, Nothing}
    arch::String
    aws_config::Any         # AWS.jl config for every call; `nothing` = global_aws_config(region)
end

function Session(;
    cfg::Config,
    workers::Int = 10,
    cpu::Int = 1,
    memory_gb::Int = 2,
    backend::String = "fargate",
    spot::Bool = false,
    max_cost::Union{Float64, Nothing} = nothing,
    cost_alert::Union{Float64, Nothing} = nothing,
    timeout::Union{Int, Nothing} = nothing,
    arch::String = "amd64",
    aws_config = nothing,
)
    Session(cfg, workers, cpu, memory_gb, backend, spot, max_cost, cost_alert, timeout, arch,
            aws_config)
end

_aws_config(cfg::Config, aws_config) =
    aws_config === nothing ? global_aws_config(region=cfg.region) : aws_config
_aws_config(session::Session) = _aws_config(session.cfg, session.aws_config)

function run!(session::Session, items::Vector, fn::Function, image_uri::String;
              on_error=nothing) :: Vector
    isempty(items) && return []

    cfg = session.cfg

    # Cost limit check BEFORE any AWS calls
    rate = estimate_cost_per_hour(session.cpu, session.memory_gb, session.workers)
    if session.max_cost !== nothing
        est = estimate_cost(session.cpu, session.memory_gb, session.workers, 1.0)
        if est > session.max_cost
            throw(BurstCostLimitError(session.max_cost, est, []))
        end
    end

    aws_config = _aws_config(session)

    actual_workers = min(session.workers, length(items))

    # Quota check
    if cfg.fargate_quota_vcpu > 0
        max_workers = floor(Int, cfg.fargate_quota_vcpu / session.cpu)
        if max_workers < actual_workers
            print_quota_warning(actual_workers, actual_workers * session.cpu,
                                max_workers, max_workers * session.cpu)
            actual_workers = max_workers
        end
    end

    chunks = chunk_items(items, actual_workers)
    chunk_count = length(chunks)
    avg_chunk = length(items) / chunk_count

    print_start(actual_workers)
    print_cost_estimate(rate)
    print_processing(length(items), actual_workers)
    print_chunks(chunk_count, Float64(avg_chunk))

    if session.cost_alert !== nothing && rate > session.cost_alert
        print_cost_alert(session.cost_alert)
    end

    session_id = generate_session_id()
    start_time = time()

    # Write manifest
    manifest = Dict(
        "session_id" => session_id,
        "language" => "julia",
        "library_version" => string(LIBRARY_VERSION),
        "status" => "initializing",
        "workers_requested" => session.workers,
        "workers_actual" => actual_workers,
        "cpu" => session.cpu,
        "memory_gb" => session.memory_gb,
        "backend" => session.backend,
        "spot" => session.spot,
        "region" => cfg.region,
        "cost_estimate_per_hour" => rate,
        "task_count" => chunk_count,
        "chunk_count" => chunk_count,
        "tasks_total" => chunk_count,
        "tasks_complete" => 0,
        "tasks_failed" => 0,
        "workers_active" => 0,
        "cost_actual" => 0.0,
        "created_at" => Dates.format(now(UTC), "yyyy-mm-ddTHH:MM:SSZ"),
    )
    _s3_put(aws_config, cfg.s3_bucket, _manifest_key(session_id), JSON3.write(manifest))

    # Upload task files
    for (i, chunk) in enumerate(chunks)
        task_data = serialize_task(fn, chunk)
        _s3_put(aws_config, cfg.s3_bucket, _task_key(session_id, i - 1, "task"), task_data)
    end

    # Launch workers
    _launch_workers!(session, aws_config, session_id, image_uri, chunk_count)
    print_submitted(chunk_count)

    # Poll until every chunk is done or failed
    deadline = session.timeout !== nothing ? start_time + session.timeout : nothing
    statuses = _poll_until_done!(session, aws_config, cfg.s3_bucket, session_id, chunk_count,
                                 start_time, deadline)

    # Download every result before deleting anything
    outcomes = _download_chunks(aws_config, cfg.s3_bucket, session_id, statuses, length.(chunks))

    elapsed = time() - start_time
    print_completed("$(round(elapsed, digits=1))s")
    actual_cost = estimate_cost(session.cpu, session.memory_gb, actual_workers, elapsed / 3600)
    print_actual_cost(actual_cost)

    _cleanup_tasks!(aws_config, cfg.s3_bucket, session_id, chunk_count)

    _assemble(outcomes, length.(chunks); on_error=on_error)
end

"""
    _download_chunks(aws_config, bucket, session_id, statuses, sizes) -> Vector

Downloads each chunk's outcome in parallel: the decoded `.result` vector of a
`done` chunk, or a `BurstError` for a `failed` chunk (its `.error` text) and
for a `done` chunk whose result is missing, unreadable or of the wrong length.
`sizes[i]` is chunk `i`'s item count, or `nothing` when unknown.
"""
function _download_chunks(aws_config, bucket::String, session_id::String,
                          statuses::Vector{String}, sizes) :: Vector{Any}
    outcomes = Vector{Any}(undef, length(statuses))
    @sync for i in eachindex(statuses)
        @async outcomes[i] = _download_chunk(aws_config, bucket, session_id, i - 1,
                                             statuses[i], sizes[i])
    end
    outcomes
end

function _download_chunk(aws_config, bucket::String, session_id::String, index::Int,
                         status::String, expected)
    tid = task_id(index)
    if status != "done"
        msg = _s3_get_text(aws_config, bucket, _task_key(session_id, index, "error"))
        return BurstError(something(msg, "$(tid) failed (no .error object)"))
    end
    data = _s3_get(aws_config, bucket, _task_key(session_id, index, "result"))
    data === nothing && return BurstError("$(tid) is done but its .result object is missing")
    result = try
        deserialize_result(data)
    catch e
        return BurstError("$(tid): could not decode .result: $(sprint(showerror, e))")
    end
    if !(result isa AbstractVector)
        return BurstError("$(tid): .result is a $(typeof(result)), not a Vector")
    elseif expected !== nothing && length(result) != expected
        return BurstError("$(tid): .result has $(length(result)) entries, expected $(expected)")
    end
    result
end

"""
    _assemble(outcomes, sizes; on_error=nothing) -> Vector

Flattens per-chunk outcomes into one entry per item, in input order. A failed
chunk contributes its error to each of its items. With no failures it returns
the results. Otherwise it throws `BurstPartialError`, or, with `on_error`,
replaces each failed item with `on_error(ErrorException(message))`.
"""
function _assemble(outcomes::Vector, sizes::Vector{Int}; on_error=nothing) :: Vector
    n = sum(sizes; init=0)
    results = Vector{Any}(nothing, n)
    errors  = Vector{Any}(nothing, n)
    pos = 0
    for (outcome, len) in zip(outcomes, sizes)
        if outcome isa BurstError
            for j in 1:len
                errors[pos + j] = BurstError(outcome.message)
            end
        else
            results[pos+1:pos+len] = outcome
        end
        pos += len
    end

    failed = count(!isnothing, errors)
    failed == 0 && return identity.(results)
    on_error === nothing && throw(BurstPartialError(results, errors, failed, n - failed))
    for i in 1:n
        if errors[i] !== nothing
            results[i] = on_error(ErrorException(errors[i].message))
        end
    end
    identity.(results)
end

function _register_task_definition(aws_config, session::Session, cfg, session_id::String,
                                    image_uri::String) :: String
    family = "burst-$(session_id)"
    container_definitions = [Dict(
        "name" => "burst-worker",
        "image" => image_uri,
        "essential" => true,
        "environment" => [
            Dict("name" => "BURST_LANG", "value" => "julia"),
        ],
        "logConfiguration" => Dict(
            "logDriver" => "awslogs",
            "options" => Dict(
                "awslogs-group" => "/burst/workers",
                "awslogs-region" => cfg.region,
                "awslogs-stream-prefix" => "burst",
                "awslogs-create-group" => "true",
            ),
        ),
    )]
    params = Dict{String,Any}(
        "taskRoleArn" => cfg.task_role_arn,
        "executionRoleArn" => cfg.execution_role_arn,
        "networkMode" => "awsvpc",
        "requiresCompatibilities" => ["FARGATE"],
        "cpu" => string(session.cpu * 1024),
        "memory" => string(session.memory_gb * 1024),
        "runtimePlatform" => Dict(
            "cpuArchitecture" => session.arch == "arm64" ? "ARM64" : "X86_64",
            "operatingSystemFamily" => "LINUX",
        ),
    )
    resp = ECS.register_task_definition(container_definitions, family, params;
                                        aws_config=aws_config)
    return resp["taskDefinition"]["taskDefinitionArn"]
end

# XMLDict gives a single <item> as a dict and several as a vector.
function _xml_items(set)
    set isa AbstractDict || return Any[]
    items = get(set, "item", nothing)
    items === nothing && return Any[]
    items isa AbstractVector ? items : Any[items]
end

"""
    _default_subnets(aws_config) -> Vector{String}

The default-for-AZ subnets of the region's default VPC, where `RunTask` places
Fargate workers. This is the network aji uses. Throws `BurstSetupError` when
there is no default VPC or it has no default subnets.
"""
function _default_subnets(aws_config) :: Vector{String}
    vpcs = EC2.describe_vpcs(
        Dict{String,Any}("Filter" => [Dict("Name" => "isDefault", "Value" => ["true"])]);
        aws_config=aws_config)
    vpc_items = _xml_items(get(parse(vpcs), "vpcSet", nothing))
    if isempty(vpc_items)
        throw(BurstSetupError(
            "network",
            "no default VPC in region $(AWS.region(aws_config))",
            "Create one with 'aws ec2 create-default-vpc'; Fatou.jl runs Fargate workers in the default VPC's subnets",
        ))
    end
    vpc_id = vpc_items[1]["vpcId"]
    subnets = EC2.describe_subnets(
        Dict{String,Any}("Filter" => [
            Dict("Name" => "vpc-id", "Value" => [vpc_id]),
            Dict("Name" => "default-for-az", "Value" => ["true"]),
        ]);
        aws_config=aws_config)
    ids = String[item["subnetId"] for item in _xml_items(get(parse(subnets), "subnetSet", nothing))]
    if isempty(ids)
        throw(BurstSetupError(
            "network",
            "no default subnets in default VPC $(vpc_id)",
            "Create them with 'aws ec2 create-default-subnet --availability-zone <az>' for each availability zone",
        ))
    end
    ids
end

"""
    _launch_workers!(session, aws_config, session_id, image_uri, chunk_count) -> Vector{String}

Registers the session's task definition and starts one ECS task per chunk.
Returns the task ARNs in chunk order. Throws `BurstError` if ECS reports a
failure for any task.
"""
function _launch_workers!(session::Session, aws_config, session_id::String,
                           image_uri::String, chunk_count::Int) :: Vector{String}
    cfg = session.cfg
    subnets = session.backend == "fargate" ? _default_subnets(aws_config) : String[]
    task_def_arn = _register_task_definition(aws_config, session, cfg, session_id, image_uri)
    task_arns = String[]
    for i in 0:(chunk_count - 1)
        tid = task_id(i)
        overrides = Dict(
            "containerOverrides" => [Dict(
                "name" => "burst-worker",
                "environment" => [
                    Dict("name" => "BURST_SESSION_ID", "value" => session_id),
                    Dict("name" => "BURST_TASK_ID",    "value" => tid),
                    Dict("name" => "BURST_S3_BUCKET",  "value" => cfg.s3_bucket),
                    Dict("name" => "BURST_REGION",     "value" => cfg.region),
                    Dict("name" => "BURST_LANG",       "value" => "julia"),
                    Dict("name" => "BURST_MODE",       "value" => "task"),
                ],
            )],
        )
        params = Dict{String,Any}(
            "cluster" => cfg.ecs_cluster,
            "launchType" => uppercase(session.backend),
            "overrides" => overrides,
        )
        if session.backend == "fargate"
            params["networkConfiguration"] = Dict(
                "awsvpcConfiguration" => Dict(
                    "subnets" => subnets,
                    "assignPublicIp" => "ENABLED",
                ),
            )
        end
        resp = parse(ECS.run_task(task_def_arn, params; aws_config=aws_config))
        failures = get(resp, "failures", [])
        if !isempty(failures)
            f = first(failures)
            reason = get(f, "reason", "unknown reason")
            detail = get(f, "detail", nothing)
            throw(BurstError("launching $(tid): ECS RunTask failure: $(reason)" *
                             (detail === nothing ? "" : " — $(detail)")))
        end
        tasks = get(resp, "tasks", [])
        isempty(tasks) && throw(BurstError("launching $(tid): ECS RunTask returned no task"))
        push!(task_arns, first(tasks)["taskArn"])
    end
    task_arns
end

function _read_statuses(aws_config, bucket::String, session_id::String, chunk_count::Int) :: Vector{String}
    [something(_s3_get_text(aws_config, bucket, _task_key(session_id, i, "status")), "pending")
     for i in 0:(chunk_count - 1)]
end

function _count_statuses(aws_config, bucket::String, session_id::String, chunk_count::Int) :: Tuple{Int,Int}
    statuses = _read_statuses(aws_config, bucket, session_id, chunk_count)
    count(==("done"), statuses), count(==("failed"), statuses)
end

"""
    _poll_until_done!(session, aws_config, bucket, session_id, chunk_count, start_time, deadline)

Reads every chunk's `.status` every 2 seconds until each is `done` or
`failed`, and returns the statuses in chunk order. Throws `BurstTimeoutError`
once `deadline` (a `time()` value, or `nothing`) has passed.
"""
function _poll_until_done!(session::Session, aws_config, bucket::String, session_id::String,
                           chunk_count::Int, start_time::Float64,
                           deadline::Union{Float64, Nothing}) :: Vector{String}
    while true
        if deadline !== nothing && time() > deadline
            elapsed = time() - start_time
            status = SessionStatus(session_id, "running", chunk_count, 0, 0, 0,
                                   elapsed, 0.0, estimate_cost_per_hour(session.cpu, session.memory_gb, session.workers))
            throw(BurstTimeoutError(session_id, session.timeout, status))
        end

        statuses = _read_statuses(aws_config, bucket, session_id, chunk_count)
        finished = count(st -> st == "done" || st == "failed", statuses)
        elapsed = time() - start_time
        print_progress(finished, chunk_count, "$(round(elapsed, digits=1))s")

        finished >= chunk_count && return statuses

        sleep(2.0)
    end
end

function _cleanup_tasks!(aws_config, bucket::String, session_id::String, chunk_count::Int)
    keys = String[]
    for i in 0:(chunk_count - 1)
        for suffix in ("task", "result", "status", "error")
            push!(keys, _task_key(session_id, i, suffix))
        end
    end
    _s3_delete_objects(aws_config, bucket, keys)
end

# ── DetachedSession ───────────────────────────────────────────────────────────

struct DetachedSession
    session_id::String
    cfg::Config
    aws_config::Any         # `nothing` = global_aws_config(region=cfg.region)
end

DetachedSession(session_id::String, cfg::Config) = DetachedSession(session_id, cfg, nothing)

function status(ds::DetachedSession) :: SessionStatus
    aws_config = _aws_config(ds.cfg, ds.aws_config)
    data = _s3_get(aws_config, ds.cfg.s3_bucket, _manifest_key(ds.session_id))
    data === nothing && throw(BurstError("Session $(ds.session_id) manifest not found"))
    m = JSON3.read(String(data))
    SessionStatus(
        m[:session_id],
        m[:status],
        m[:tasks_total],
        get(m, :tasks_complete, 0),
        get(m, :tasks_failed, 0),
        get(m, :workers_active, 0),
        get(m, :elapsed_seconds, 0.0),
        get(m, :cost_actual, 0.0),
        get(m, :cost_estimate_per_hour, 0.0),
    )
end

function collect!(ds::DetachedSession; timeout::Union{Int, Nothing} = nothing) :: Vector
    aws_config = _aws_config(ds.cfg, ds.aws_config)
    data = _s3_get(aws_config, ds.cfg.s3_bucket, _manifest_key(ds.session_id))
    data === nothing && throw(BurstError("Session $(ds.session_id) manifest not found"))
    m = JSON3.read(String(data))
    chunk_count = m[:chunk_count]
    cpu = get(m, :cpu, 1)
    memory_gb = get(m, :memory_gb, 1)
    workers = get(m, :workers_actual, chunk_count)

    rate = estimate_cost_per_hour(cpu, memory_gb, workers)
    session = Session(cfg=ds.cfg, workers=workers, cpu=cpu, memory_gb=memory_gb, timeout=timeout,
                      aws_config=ds.aws_config)

    start_time = time()
    deadline = timeout !== nothing ? start_time + timeout : nothing
    statuses = _poll_until_done!(session, aws_config, ds.cfg.s3_bucket, ds.session_id,
                                 chunk_count, start_time, deadline)

    outcomes = _download_chunks(aws_config, ds.cfg.s3_bucket, ds.session_id, statuses,
                                fill(nothing, chunk_count))
    # A failed chunk has no result to count, so read its item count from its .task.
    sizes = [outcome isa BurstError ?
                 _task_size(aws_config, ds.cfg.s3_bucket, ds.session_id, i - 1) : length(outcome)
             for (i, outcome) in enumerate(outcomes)]
    _assemble(outcomes, sizes)
end

function _task_size(aws_config, bucket::String, session_id::String, index::Int) :: Int
    data = _s3_get(aws_config, bucket, _task_key(session_id, index, "task"))
    data === nothing && throw(BurstError(
        "$(task_id(index)) failed and its .task object is gone, so its item count is unknown"))
    length(deserialize_task(data)[2])
end

function cleanup!(ds::DetachedSession)
    aws_config = _aws_config(ds.cfg, ds.aws_config)
    bucket = ds.cfg.s3_bucket
    prefix = "sessions/$(ds.session_id)/"

    # List all objects under the session prefix
    keys = String[]
    continuation_token = nothing
    while true
        params = Dict("prefix" => prefix)
        if continuation_token !== nothing
            params["continuation-token"] = continuation_token
        end
        resp = S3.list_objects_v2(bucket, params; aws_config=aws_config)
        for obj in get(resp, :Contents, [])
            push!(keys, obj[:Key])
        end
        if get(resp, :IsTruncated, false)
            continuation_token = resp[:NextContinuationToken]
        else
            break
        end
    end

    isempty(keys) && return
    _s3_delete_objects(aws_config, bucket, keys)
end

function attach(session_id::String; cfg::Union{Config, Nothing} = nothing,
                aws_config = nothing) :: DetachedSession
    if cfg === nothing
        cfg = load_config()
    end
    DetachedSession(session_id, cfg, aws_config)
end
