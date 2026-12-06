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
    # As ARCHITECTURE.md and aji: min(n, length) chunks of length ÷ chunks
    # items each, the last chunk absorbing the remainder.
    (isempty(items) || n <= 0) && return Vector{Vector}()
    n_chunks = min(n, length(items))
    size = length(items) ÷ n_chunks
    chunks = Vector{Vector}(undef, n_chunks)
    for k in 1:n_chunks
        first_i = firstindex(items) + (k - 1) * size
        last_i = k == n_chunks ? lastindex(items) : first_i + size - 1
        chunks[k] = collect(items[first_i:last_i])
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
    env_hash::String        # worker image's environment hash, for the manifest ("" if unknown)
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
    env_hash::String = "",
)
    Session(cfg, workers, cpu, memory_gb, backend, spot, max_cost, cost_alert, timeout, arch,
            aws_config, env_hash)
end

_aws_config(cfg::Config, aws_config) =
    aws_config === nothing ? global_aws_config(region=cfg.region) : aws_config
_aws_config(session::Session) = _aws_config(session.cfg, session.aws_config)

function run!(session::Session, items::Vector, fn::Function, image_uri::String;
              on_error=nothing) :: Vector
    isempty(items) && return []

    cfg = session.cfg
    _preflight(session)   # resource and cost checks, before any AWS call
    rate = estimate_cost_per_hour(session.cpu, session.memory_gb, session.workers)

    aws_config = _aws_config(session)

    actual_workers = min(session.workers, length(items))

    # Quota check
    if cfg.fargate_quota_vcpu > 0
        max_workers = floor(Int, cfg.fargate_quota_vcpu / session.cpu)
        # A quota that fits fewer workers warns and uses that many; one that
        # fits none is an error, as in aji.
        max_workers < 1 && throw(BurstQuotaError(actual_workers, 0, "fargate_quota_vcpu",
                                                 cfg.fargate_quota_vcpu))
        if max_workers < actual_workers
            print_quota_warning(actual_workers, actual_workers * session.cpu,
                                max_workers, max_workers * session.cpu)
            actual_workers = max_workers
        end
    end

    chunks = chunk_items(items, actual_workers)
    chunk_count = length(chunks)
    avg_chunk = length(items) ÷ chunk_count

    print_start(actual_workers)
    print_cost_estimate(rate)
    print_processing(length(items), actual_workers)
    print_chunks(chunk_count, avg_chunk)

    if session.cost_alert !== nothing && rate > session.cost_alert
        print_cost_alert(session.cost_alert)
    end

    session_id = generate_session_id()
    start_time = time()
    bucket = cfg.s3_bucket

    manifest = Dict{String,Any}(
        "session_id" => session_id,
        "language" => "julia",
        "library_version" => string(LIBRARY_VERSION),
        "env_hash" => session.env_hash,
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
        "elapsed_seconds" => 0.0,
        "cost_actual" => 0.0,
        "created_at" => _utc_timestamp(),
    )
    _write_manifest!(aws_config, bucket, manifest; required=true)

    # Upload task files
    for (i, chunk) in enumerate(chunks)
        task_data = serialize_task(fn, chunk)
        _s3_put(aws_config, bucket, _task_key(session_id, i - 1, "task"), task_data)
    end

    # Launch workers; _launch_workers! stops what it started if a launch fails.
    print_submitting()
    task_def_arn, task_arns = try
        _launch_workers!(session, aws_config, session_id, image_uri, chunk_count)
    catch
        _update_manifest!(aws_config, bucket, manifest, start_time; status="failed")
        rethrow()
    end
    print_submitted(chunk_count)
    _update_manifest!(aws_config, bucket, manifest, start_time;
                      status="running", workers_active=length(task_arns))

    # Poll until every chunk is done or failed. A timeout leaves the tasks
    # running for attach/collect!; any other error or an interrupt stops them.
    deadline = session.timeout !== nothing ? start_time + session.timeout : nothing
    statuses = try
        _poll_until_done!(session, aws_config, bucket, session_id, chunk_count,
                          start_time, deadline; task_arns=task_arns)
    catch e
        if !(e isa BurstTimeoutError)
            _stop_tasks(aws_config, cfg.ecs_cluster, task_arns, "Fatou.jl session aborted")
            _deregister_task_definition(aws_config, task_def_arn)
            _update_manifest!(aws_config, bucket, manifest, start_time; status="failed")
        end
        rethrow()
    end

    # Download every result before deleting anything
    outcomes = _download_chunks(aws_config, bucket, session_id, statuses, length.(chunks))

    elapsed = time() - start_time
    print_completed(format_duration(elapsed))
    actual_cost = estimate_cost(session.cpu, session.memory_gb, actual_workers, elapsed / 3600)
    print_actual_cost(actual_cost)

    _cleanup_tasks!(aws_config, bucket, session_id, chunk_count)
    _deregister_task_definition(aws_config, task_def_arn)

    failed_chunks = count(o -> o isa BurstError, outcomes)
    _update_manifest!(aws_config, bucket, manifest, start_time;
        status = failed_chunks == 0 ? "complete" : failed_chunks == chunk_count ? "failed" : "partial",
        tasks_complete = chunk_count - failed_chunks, tasks_failed = failed_chunks,
        workers_active = 0, cost_actual = actual_cost)

    _assemble(outcomes, length.(chunks); on_error=on_error)
end

"""
    _preflight(session)

The checks that need no AWS call: `workers`, `cpu` and `memory_gb` are at
least 1 (`ArgumentError`), and the hourly cost estimate is within `max_cost`
(`BurstCostLimitError`). `cloud_pmap` runs them before building the worker
image; `run!` runs them again.
"""
function _preflight(session::Session) :: Nothing
    for (name, value) in (("workers", session.workers), ("cpu", session.cpu),
                          ("memory_gb", session.memory_gb))
        value >= 1 || throw(ArgumentError("$(name) must be at least 1, got $(value)"))
    end
    if session.max_cost !== nothing
        est = estimate_cost(session.cpu, session.memory_gb, session.workers, 1.0)
        est > session.max_cost && throw(BurstCostLimitError(session.max_cost, est, []))
    end
    nothing
end

_utc_timestamp() = Dates.format(now(UTC), "yyyy-mm-ddTHH:MM:SSZ")

# The first manifest write must succeed (it is the session's record); later
# updates are best effort, so a failed write doesn't fail the map.
function _write_manifest!(aws_config, bucket::String, manifest::AbstractDict; required::Bool=false)
    manifest["updated_at"] = _utc_timestamp()
    try
        _s3_put(aws_config, bucket, _manifest_key(manifest["session_id"]), JSON3.write(manifest))
    catch e
        required && rethrow()
        @warn "Fatou.jl: could not update manifest for $(manifest["session_id"])" exception=e
    end
    nothing
end

function _update_manifest!(aws_config, bucket::String, manifest::AbstractDict, start_time::Float64;
                           fields...)
    for (k, v) in fields
        manifest[string(k)] = v
    end
    manifest["elapsed_seconds"] = time() - start_time
    _write_manifest!(aws_config, bucket, manifest)
end

function _stop_tasks(aws_config, cluster::String, task_arns, reason::String) :: Nothing
    for arn in task_arns
        try
            ECS.stop_task(arn, Dict("cluster" => cluster, "reason" => reason); aws_config=aws_config)
        catch e
            @warn "Fatou.jl: could not stop ECS task $(arn)" exception=e
        end
    end
    nothing
end

function _deregister_task_definition(aws_config, task_def_arn) :: Nothing
    task_def_arn === nothing && return nothing
    try
        ECS.deregister_task_definition(task_def_arn; aws_config=aws_config)
    catch e
        @warn "Fatou.jl: could not deregister task definition $(task_def_arn)" exception=e
    end
    nothing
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
    _launch_workers!(session, aws_config, session_id, image_uri, chunk_count) -> (task_def_arn, task_arns)

Registers the session's task definition and starts one ECS task per chunk,
each with `startedBy = session_id`. Returns the task definition ARN and the
task ARNs in chunk order. If a launch fails it stops the tasks it already
started, deregisters the task definition, and throws (`BurstError` when ECS
reports a failure).
"""
function _launch_workers!(session::Session, aws_config, session_id::String,
                           image_uri::String, chunk_count::Int) :: Tuple{String, Vector{String}}
    cfg = session.cfg
    subnets = session.backend == "fargate" ? _default_subnets(aws_config) : String[]
    task_def_arn = _register_task_definition(aws_config, session, cfg, session_id, image_uri)
    task_arns = String[]
    try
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
                "overrides" => overrides,
                "startedBy" => session_id,
            )
            if session.spot && session.backend == "fargate"
                # As aji does: Spot capacity through the cluster's FARGATE_SPOT
                # capacity provider (burst-core setup associates it). RunTask
                # takes a strategy or a launch type, not both.
                params["capacityProviderStrategy"] =
                    [Dict("capacityProvider" => "FARGATE_SPOT", "weight" => 1)]
            else
                params["launchType"] = uppercase(session.backend)
            end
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
    catch
        _stop_tasks(aws_config, cfg.ecs_cluster, task_arns, "Fatou.jl launch failed")
        _deregister_task_definition(aws_config, task_def_arn)
        rethrow()
    end
    task_def_arn, task_arns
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
    _poll_until_done!(session, aws_config, bucket, session_id, chunk_count, start_time, deadline;
                      task_arns=String[]) -> Vector{String}

Reads every chunk's `.status` every 2 seconds until each is `done` or
`failed`, and returns the statuses in chunk order. With `task_arns` (chunk
order) it also asks ECS about unfinished chunks' tasks each poll, and fails a
chunk whose task stopped without writing a terminal status (see
`_fail_stopped_tasks!`). Throws `BurstTimeoutError` once `deadline` (a
`time()` value, or `nothing`) has passed.
"""
function _poll_until_done!(session::Session, aws_config, bucket::String, session_id::String,
                           chunk_count::Int, start_time::Float64,
                           deadline::Union{Float64, Nothing};
                           task_arns::Vector{String}=String[]) :: Vector{String}
    check_ecs = !isempty(task_arns)
    statuses = fill("pending", chunk_count)
    while true
        if deadline !== nothing && time() > deadline
            elapsed = time() - start_time
            done, failed = count(==("done"), statuses), count(==("failed"), statuses)
            status = SessionStatus(session_id, "running", chunk_count, done, failed,
                                   chunk_count - done - failed, elapsed, 0.0,
                                   estimate_cost_per_hour(session.cpu, session.memory_gb, session.workers))
            throw(BurstTimeoutError(session_id, session.timeout, status))
        end

        statuses = _read_statuses(aws_config, bucket, session_id, chunk_count)
        finished = count(st -> st == "done" || st == "failed", statuses)
        elapsed = time() - start_time
        print_progress(finished, chunk_count, format_duration(elapsed))

        finished >= chunk_count && return statuses

        if check_ecs
            marked = _fail_stopped_tasks!(aws_config, session.cfg.ecs_cluster, bucket, session_id,
                                          statuses, task_arns)
            marked === nothing && (check_ecs = false)
            marked isa Int && marked > 0 && continue   # re-read at once
        end

        sleep(2.0)
    end
end

"""
    _fail_stopped_tasks!(aws_config, cluster, bucket, session_id, statuses, task_arns)

Liveness check, as aji does it: for chunks whose status isn't terminal, asks
ECS (`DescribeTasks`) for their tasks. A task that is `STOPPED` without having
written `done` or `failed` gets `.error` ("ECS task stopped: <reason>") and
`.status` = `failed`, so its chunk fails instead of being waited for until the
timeout. A task ECS has no record of (yet) is left alone. Returns the number of
chunks it failed, or `nothing` if ECS can't be asked (for example no
`ecs:DescribeTasks` permission), after warning once.
"""
function _fail_stopped_tasks!(aws_config, cluster::String, bucket::String, session_id::String,
                              statuses::Vector{String}, task_arns::Vector{String})
    unfinished = [i for i in eachindex(statuses) if !(statuses[i] in ("done", "failed"))]
    marked = 0
    for batch in Iterators.partition(unfinished, 100)   # DescribeTasks takes up to 100 ARNs
        resp = try
            parse(ECS.describe_tasks([task_arns[i] for i in batch], Dict("cluster" => cluster);
                                     aws_config=aws_config))
        catch e
            @warn "Fatou.jl: can't read ECS task state (needs ecs:DescribeTasks); " *
                  "a worker that dies is only noticed through the timeout" exception=e
            return nothing
        end
        tasks = Dict(t["taskArn"] => t for t in get(resp, "tasks", []))
        for i in batch
            task = get(tasks, task_arns[i], nothing)
            (task === nothing || get(task, "lastStatus", "") != "STOPPED") && continue
            # The worker may have finished just before its task stopped.
            st = _s3_get_text(aws_config, bucket, _task_key(session_id, i - 1, "status"))
            if st in ("done", "failed")
                statuses[i] = st
                continue
            end
            _s3_put(aws_config, bucket, _task_key(session_id, i - 1, "error"), _stopped_reason(task))
            _s3_put(aws_config, bucket, _task_key(session_id, i - 1, "status"), "failed")
            statuses[i] = "failed"
            marked += 1
        end
    end
    marked
end

# aji's wording: "ECS task stopped: <container reason, else stoppedReason,
# else stopCode> (exit N)".
function _stopped_reason(task) :: String
    containers = get(task, "containers", [])
    reasons = [c["reason"] for c in containers if !isempty(get(c, "reason", ""))]
    exits = [c["exitCode"] for c in containers if get(c, "exitCode", nothing) !== nothing]
    detail = !isempty(reasons) ? first(reasons) :
             !isempty(get(task, "stoppedReason", "")) ? task["stoppedReason"] :
             !isempty(get(task, "stopCode", "")) ? task["stopCode"] : "no reason reported"
    "ECS task stopped: $(detail)" * (isempty(exits) ? "" : " (exit $(first(exits)))")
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

"""
    cleanup!(ds::DetachedSession)

Stops the session's ECS tasks that are still running, deregisters its task
definition, and deletes every object under `sessions/{id}/`, including the
manifest. Returns `nothing`.
"""
function cleanup!(ds::DetachedSession)
    aws_config = _aws_config(ds.cfg, ds.aws_config)
    bucket = ds.cfg.s3_bucket

    _stop_session_tasks(aws_config, ds.cfg.ecs_cluster, ds.session_id)
    _deregister_session_task_definitions(aws_config, ds.session_id)

    keys = _list_keys(aws_config, bucket, "sessions/$(ds.session_id)/")
    isempty(keys) || _s3_delete_objects(aws_config, bucket, keys)
    nothing
end

# Every key under `prefix`. The parsed XML has string keys, and one
# <Contents> element parses to a dict rather than a vector.
function _list_keys(aws_config, bucket::String, prefix::String) :: Vector{String}
    keys = String[]
    params = Dict{String,Any}("prefix" => prefix)
    while true
        resp = parse(S3.list_objects_v2(bucket, params; aws_config=aws_config))
        contents = get(resp, "Contents", [])
        for obj in (contents isa AbstractVector ? contents : [contents])
            push!(keys, obj["Key"])
        end
        get(resp, "IsTruncated", "false") == "true" || break
        params["continuation-token"] = resp["NextContinuationToken"]
    end
    keys
end

function _stop_session_tasks(aws_config, cluster::String, session_id::String) :: Nothing
    arns = try
        get(parse(ECS.list_tasks(Dict("cluster" => cluster, "startedBy" => session_id);
                                 aws_config=aws_config)), "taskArns", [])
    catch e
        @warn "Fatou.jl: could not list ECS tasks of $(session_id) (needs ecs:ListTasks)" exception=e
        return nothing
    end
    _stop_tasks(aws_config, cluster, arns, "Fatou.jl cleanup!")
end

function _deregister_session_task_definitions(aws_config, session_id::String) :: Nothing
    arns = try
        get(parse(ECS.list_task_definitions(Dict("familyPrefix" => "burst-$(session_id)");
                                            aws_config=aws_config)), "taskDefinitionArns", [])
    catch e
        @warn "Fatou.jl: could not list task definitions of $(session_id)" exception=e
        return nothing
    end
    foreach(arn -> _deregister_task_definition(aws_config, arn), arns)
end

function attach(session_id::String; cfg::Union{Config, Nothing} = nothing,
                aws_config = nothing) :: DetachedSession
    if cfg === nothing
        cfg = load_config()
    end
    DetachedSession(session_id, cfg, aws_config)
end
