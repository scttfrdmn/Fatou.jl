#!/usr/bin/env julia
"""
Standalone ECS worker entrypoint for Fatou.jl.
Self-contained — no Fatou.jl imports. Runs inside the Docker container.

Modes (via BURST_MODE env var):
  "task"   (default) — download task file, execute fn(item) for each item, upload result
  "worker"           — start Julia distributed worker, TCP-connect back to client

`main()` runs only when this file is the program (`julia worker.jl`), so tests
can `include` it and call the functions directly.
"""

using Distributed
using Serialization
using AWS
using AWS: @service
@service S3 use_response_type = true
using JLD2

function task_key(session_id::String, task_id::String, suffix::String) :: String
    "sessions/$(session_id)/tasks/$(task_id).$(suffix)"
end

function s3_put(aws_cfg, bucket::String, key::String, body::Vector{UInt8}) :: Nothing
    S3.put_object(bucket, key, Dict("body" => body); aws_config=aws_cfg)
    nothing
end

function s3_get(aws_cfg, bucket::String, key::String) :: Vector{UInt8}
    resp = S3.get_object(bucket, key; aws_config=aws_cfg)
    resp.body
end

function deserialize_task(data::Vector{UInt8}) :: Tuple{Function, Vector}
    buf = IOBuffer(data)
    if length(data) > 0 && data[1] == 0xFF
        skip(buf, 1)
        fn, items = Serialization.deserialize(buf)
        return fn, items
    end
    d = load(buf)
    return d["fn"], d["items"]
end

function serialize_result(result) :: Vector{UInt8}
    buf = IOBuffer()
    try
        jldsave(buf; result=result)
    catch
        seekstart(buf)
        truncate(buf, 0)
        write(buf, UInt8(0xFF))
        Serialization.serialize(buf, result)
    end
    take!(buf)
end

"""
    execute_task(task_data) -> Vector{UInt8}

Decodes a `.task` object, applies its function to every item, and returns the
encoded `.result`. Throws whatever the function throws.
"""
function execute_task(task_data::Vector{UInt8}) :: Vector{UInt8}
    fn, items = deserialize_task(task_data)
    # Deserializing an anonymous function defines its method in a newer world
    # than this running function; invokelatest is how Distributed calls them too.
    results = [Base.invokelatest(fn, item) for item in items]
    serialize_result(results)
end

"""
    run_task_mode(aws_cfg, bucket, session_id, task_id) -> Bool

Runs one chunk: `.status` = `running`, then `.result` and `.status` = `done`.
On any error it writes the error text to `.error` and `.status` = `failed`
and returns `false`.
"""
function run_task_mode(aws_cfg, bucket::String, session_id::String, task_id::String) :: Bool
    key(suffix) = task_key(session_id, task_id, suffix)
    s3_put(aws_cfg, bucket, key("status"), Vector{UInt8}("running"))

    try
        result_data = execute_task(s3_get(aws_cfg, bucket, key("task")))
        s3_put(aws_cfg, bucket, key("result"), result_data)
        s3_put(aws_cfg, bucket, key("status"), Vector{UInt8}("done"))
        return true
    catch e
        err_msg = sprint(showerror, e, catch_backtrace())
        println(stderr, err_msg)
        s3_put(aws_cfg, bucket, key("error"), Vector{UInt8}(err_msg))
        s3_put(aws_cfg, bucket, key("status"), Vector{UInt8}("failed"))
        return false
    end
end

function run_worker_mode() :: Nothing
    client_host = ENV["BURST_CLIENT_HOST"]
    client_port = parse(Int, ENV["BURST_CLIENT_PORT"])
    cookie = get(ENV, "BURST_CLUSTER_COOKIE", "")
    if !isempty(cookie)
        Distributed.cluster_cookie(cookie)
    end
    # Start Julia worker process that connects back to the client
    Distributed.start_worker(client_host, client_port)
    nothing
end

function main() :: Nothing
    mode = get(ENV, "BURST_MODE", "task")
    if mode == "worker"
        run_worker_mode()
    else
        aws_cfg = global_aws_config(region=get(ENV, "BURST_REGION", "us-east-1"))
        ok = run_task_mode(aws_cfg, ENV["BURST_S3_BUCKET"], ENV["BURST_SESSION_ID"],
                           ENV["BURST_TASK_ID"])
        ok || exit(1)
    end
    nothing
end

if abspath(PROGRAM_FILE) == @__FILE__
    main()
end
