"""
In-memory AWS for the unit tests.

`MockAWS()` holds S3 objects, ECR image tags, a default VPC and ECS task state,
and records every call. Pass `mock_config(mock)` as `aws_config`: AWS.jl hands
every request made with a `MockAWSConfig` to `AWS.submit_request`, which this
file overrides for that type, so no request leaves the process.

`mock.on_run_task` is called for every ECS `RunTask` with the request
parameters; tests use it to run the worker in-process. If it returns a
string, `RunTask` reports that string as a failure reason and starts no task;
if it returns `(:stopped, reason)`, the task starts and is at once `STOPPED`
with that `stoppedReason`, as when a container dies before writing a status.
"""

using AWS
using HTTP
using JSON3

mutable struct MockAWS
    objects::Dict{String,Vector{UInt8}}          # "bucket/key" => body
    calls::Vector{Any}                           # (service, operation, params)
    images::Set{String}                          # "repo:tag" present in ECR
    default_vpc::Union{String,Nothing}
    default_subnets::Vector{String}
    task_status::Dict{String,String}             # task ARN => ECS lastStatus
    task_counter::Int
    on_run_task::Function                        # (mock, params) -> nothing
    ecr_error::Union{String,Nothing}             # error code every ECR call fails with
    describe_tasks_error::Union{String,Nothing}  # error code DescribeTasks fails with
    stopped_reason::Dict{String,String}          # task ARN => stoppedReason
    started_by::Dict{String,String}              # task ARN => startedBy
    task_definitions::Dict{String,String}        # ARN => "ACTIVE" | "INACTIVE"
end

function MockAWS(; images=String[], default_vpc="vpc-0default",
                 default_subnets=["subnet-0aaa", "subnet-0bbb"],
                 on_run_task=(mock, params) -> nothing, ecr_error=nothing,
                 describe_tasks_error=nothing)
    MockAWS(Dict{String,Vector{UInt8}}(), Any[], Set{String}(images), default_vpc,
            collect(String, default_subnets), Dict{String,String}(), 0, on_run_task, ecr_error,
            describe_tasks_error, Dict{String,String}(), Dict{String,String}(), Dict{String,String}())
end

struct MockAWSConfig <: AWS.AbstractAWSConfig
    mock::MockAWS
    region::String
end

mock_config(mock::MockAWS; region="us-east-1") = MockAWSConfig(mock, region)

AWS.region(c::MockAWSConfig) = c.region
AWS.credentials(::MockAWSConfig) = nothing
AWS.max_attempts(::MockAWSConfig) = 1
AWS.generate_service_url(::MockAWSConfig, service::String, resource::String) =
    "https://$(service).mock.invalid$(resource)"

# ── Helpers for tests ─────────────────────────────────────────────────────────

"""Every version of `key` written with PutObject, oldest first, as strings."""
s3_writes(mock::MockAWS, bucket::String, key::String) =
    [String(copy(c[3].body)) for c in calls(mock, "s3", "PutObject")
     if c[3].bucket == bucket && c[3].key == key]

"""Calls recorded for `service` ("s3", "ecs", "ecr", "ec2"), optionally one operation."""
function calls(mock::MockAWS, service::String, operation::Union{String,Nothing}=nothing)
    [c for c in mock.calls if c[1] == service && (operation === nothing || c[2] == operation)]
end

s3_keys(mock::MockAWS, bucket::String) =
    sort([k[length(bucket) + 2:end] for k in keys(mock.objects) if startswith(k, bucket * "/")])

s3_object(mock::MockAWS, bucket::String, key::String) = get(mock.objects, "$bucket/$key", nothing)

put_s3_object!(mock::MockAWS, bucket::String, key::String, body) =
    (mock.objects["$bucket/$key"] = Vector{UInt8}(body); nothing)

# ── Request handling ──────────────────────────────────────────────────────────

function AWS.submit_request(aws::MockAWSConfig, request::AWS.Request; return_headers=nothing)
    mock = aws.mock
    status, content_type, body, error_code = if request.service == "s3"
        _mock_s3(mock, request)
    elseif request.service in ("ecs", "ecr")
        _mock_json(mock, request)
    elseif request.service == "ec2"
        _mock_ec2(mock, request)
    else
        error("MockAWS: unhandled service $(request.service)")
    end

    response = HTTP.Response(status, ["Content-Type" => content_type])
    if status >= 300
        cause = HTTP.StatusError(status, request.request_method, request.url, response)
        throw(AWS.AWSException(error_code, String(copy(body)), nothing, cause))
    end
    return AWS.Response(response, IOBuffer(body))
end

_bytes(content) = content isa AbstractString ? Vector{UInt8}(content) : Vector{UInt8}(content)

function _mock_s3(mock::MockAWS, request::AWS.Request)
    path, query = let parts = split(request.resource, '?'; limit=2)
        HTTP.unescapeuri(parts[1]), length(parts) > 1 ? HTTP.queryparams(parts[2]) : Dict{String,String}()
    end
    bucket, key = let segs = split(lstrip(path, '/'), '/'; limit=2)
        String(segs[1]), length(segs) > 1 ? String(segs[2]) : ""
    end
    method = request.request_method
    xml = "application/xml"

    if method == "PUT" && !isempty(key)
        push!(mock.calls, ("s3", "PutObject", (bucket=bucket, key=key, body=_bytes(request.content))))
        mock.objects["$bucket/$key"] = _bytes(request.content)
        return 200, xml, UInt8[], ""
    elseif method == "GET" && get(query, "list-type", "") == "2"
        prefix = get(query, "prefix", "")
        push!(mock.calls, ("s3", "ListObjectsV2", (bucket=bucket, prefix=prefix)))
        matching = sort([k[length(bucket) + 2:end] for k in keys(mock.objects)
                         if startswith(k, "$bucket/$prefix")])
        contents = join(["<Contents><Key>$k</Key></Contents>" for k in matching])
        body = """<?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult><Name>$bucket</Name><Prefix>$prefix</Prefix>
            <KeyCount>$(length(matching))</KeyCount>$contents<IsTruncated>false</IsTruncated></ListBucketResult>"""
        return 200, xml, Vector{UInt8}(body), ""
    elseif method == "GET" && !isempty(key)
        push!(mock.calls, ("s3", "GetObject", (bucket=bucket, key=key)))
        haskey(mock.objects, "$bucket/$key") ||
            return 404, xml, Vector{UInt8}("The specified key does not exist."), "NoSuchKey"
        return 200, "application/octet-stream", copy(mock.objects["$bucket/$key"]), ""
    elseif method == "DELETE" && !isempty(key)
        push!(mock.calls, ("s3", "DeleteObject", (bucket=bucket, key=key)))
        delete!(mock.objects, "$bucket/$key")
        return 204, xml, UInt8[], ""
    end
    error("MockAWS: unhandled S3 request $method $(request.resource)")
end

function _json(x)
    return 200, "application/x-amz-json-1.1", Vector{UInt8}(JSON3.write(x)), ""
end

function _mock_json(mock::MockAWS, request::AWS.Request)
    operation = String(last(split(request.headers["X-Amz-Target"], '.')))
    params = JSON3.read(String(_bytes(request.content)), Dict{String,Any})
    push!(mock.calls, (request.service, operation, params))

    if request.service == "ecr" && mock.ecr_error !== nothing
        return 400, "application/x-amz-json-1.1", Vector{UInt8}("mock $(mock.ecr_error)"), mock.ecr_error
    elseif request.service == "ecr" && operation == "DescribeImages"
        repo = params["repositoryName"]
        tag = params["imageIds"][1]["imageTag"]
        "$repo:$tag" in mock.images ||
            return 400, "application/x-amz-json-1.1",
                   Vector{UInt8}("The image with imageId {imageTag:'$tag'} does not exist"),
                   "ImageNotFoundException"
        return _json(Dict("imageDetails" => [Dict("repositoryName" => repo, "imageTags" => [tag])]))
    elseif operation == "RegisterTaskDefinition"
        family = params["family"]
        arn = "arn:aws:ecs:us-east-1:123456789012:task-definition/$(family):1"
        mock.task_definitions[arn] = "ACTIVE"
        return _json(Dict("taskDefinition" => Dict(
            "taskDefinitionArn" => arn, "family" => family, "revision" => 1)))
    elseif operation == "DeregisterTaskDefinition"
        mock.task_definitions[params["taskDefinition"]] = "INACTIVE"
        return _json(Dict("taskDefinition" => Dict("taskDefinitionArn" => params["taskDefinition"])))
    elseif operation == "ListTaskDefinitions"
        prefix = get(params, "familyPrefix", "")
        arns = sort([a for (a, st) in mock.task_definitions
                     if st == get(params, "status", "ACTIVE") &&
                        startswith(split(last(split(a, '/')), ':')[1], prefix)])
        return _json(Dict("taskDefinitionArns" => arns))
    elseif operation == "RunTask"
        outcome = mock.on_run_task(mock, params)
        if outcome isa AbstractString
            return _json(Dict("tasks" => [], "failures" => [Dict("reason" => outcome)]))
        end
        mock.task_counter += 1
        arn = "arn:aws:ecs:us-east-1:123456789012:task/burst-cluster/$(lpad(mock.task_counter, 32, '0'))"
        mock.task_status[arn] = "RUNNING"
        haskey(params, "startedBy") && (mock.started_by[arn] = params["startedBy"])
        if outcome isa Tuple && first(outcome) === :stopped
            mock.task_status[arn] = "STOPPED"
            mock.stopped_reason[arn] = outcome[2]
        end
        return _json(Dict("tasks" => [Dict("taskArn" => arn, "lastStatus" => "PROVISIONING")],
                          "failures" => []))
    elseif operation == "StopTask"
        mock.task_status[params["task"]] = "STOPPED"
        mock.stopped_reason[params["task"]] = get(params, "reason", "Task stopped by user")
        return _json(Dict("task" => Dict("taskArn" => params["task"], "lastStatus" => "STOPPED")))
    elseif operation == "DescribeTasks"
        mock.describe_tasks_error === nothing ||
            return 400, "application/x-amz-json-1.1", Vector{UInt8}("mock $(mock.describe_tasks_error)"),
                   mock.describe_tasks_error
        tasks = [Dict("taskArn" => t, "lastStatus" => mock.task_status[t],
                      "stoppedReason" => get(mock.stopped_reason, t, ""),
                      "containers" => [Dict("name" => "burst-worker")])
                 for t in params["tasks"] if haskey(mock.task_status, t)]
        failures = [Dict("arn" => t, "reason" => "MISSING") for t in params["tasks"]
                    if !haskey(mock.task_status, t)]
        return _json(Dict("tasks" => tasks, "failures" => failures))
    elseif operation == "ListTasks"
        want = get(params, "desiredStatus", "RUNNING")
        arns = sort([a for (a, st) in mock.task_status
                     if get(mock.started_by, a, nothing) == get(params, "startedBy", nothing) &&
                        (want == "RUNNING" ? st != "STOPPED" : st == "STOPPED")])
        return _json(Dict("taskArns" => arns))
    end
    error("MockAWS: unhandled $(request.service) operation $operation")
end

function _mock_ec2(mock::MockAWS, request::AWS.Request)
    form = HTTP.queryparams(String(_bytes(request.content)))
    operation = form["Action"]
    push!(mock.calls, ("ec2", operation, form))
    xml = "text/xml;charset=UTF-8"
    ns = "xmlns=\"http://ec2.amazonaws.com/doc/2016-11-15/\""

    if operation == "DescribeVpcs"
        items = mock.default_vpc === nothing ? "" :
            "<item><vpcId>$(mock.default_vpc)</vpcId><isDefault>true</isDefault></item>"
        body = """<?xml version="1.0" encoding="UTF-8"?>
            <DescribeVpcsResponse $ns><requestId>r-1</requestId><vpcSet>$items</vpcSet></DescribeVpcsResponse>"""
        return 200, xml, Vector{UInt8}(body), ""
    elseif operation == "DescribeSubnets"
        items = join(["<item><subnetId>$s</subnetId><vpcId>$(mock.default_vpc)</vpcId><defaultForAz>true</defaultForAz></item>"
                      for s in mock.default_subnets])
        body = """<?xml version="1.0" encoding="UTF-8"?>
            <DescribeSubnetsResponse $ns><requestId>r-2</requestId><subnetSet>$items</subnetSet></DescribeSubnetsResponse>"""
        return 200, xml, Vector{UInt8}(body), ""
    end
    error("MockAWS: unhandled EC2 operation $operation")
end
