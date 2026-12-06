"""
In-memory AWS for the unit tests.

`MockAWS()` holds S3 objects, ECR image tags, a default VPC and ECS task state,
and records every call. Pass `mock_config(mock)` as `aws_config`: AWS.jl hands
every request made with a `MockAWSConfig` to `AWS.submit_request`, which this
file overrides for that type, so no request leaves the process.

`mock.on_run_task` is called for every ECS `RunTask` with the request
parameters; tests use it to run the worker in-process. If it returns a
string, `RunTask` reports that string as a failure reason and starts no task.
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
end

function MockAWS(; images=String[], default_vpc="vpc-0default",
                 default_subnets=["subnet-0aaa", "subnet-0bbb"],
                 on_run_task=(mock, params) -> nothing, ecr_error=nothing)
    MockAWS(Dict{String,Vector{UInt8}}(), Any[], Set{String}(images), default_vpc,
            collect(String, default_subnets), Dict{String,String}(), 0, on_run_task, ecr_error)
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
        push!(mock.calls, ("s3", "PutObject", (bucket=bucket, key=key)))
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
        return _json(Dict("taskDefinition" => Dict(
            "taskDefinitionArn" => "arn:aws:ecs:us-east-1:123456789012:task-definition/$(family):1",
            "family" => family, "revision" => 1)))
    elseif operation == "DeregisterTaskDefinition"
        return _json(Dict("taskDefinition" => Dict("taskDefinitionArn" => params["taskDefinition"])))
    elseif operation == "RunTask"
        failure = mock.on_run_task(mock, params)
        if failure isa AbstractString
            return _json(Dict("tasks" => [], "failures" => [Dict("reason" => failure)]))
        end
        mock.task_counter += 1
        arn = "arn:aws:ecs:us-east-1:123456789012:task/burst-cluster/$(lpad(mock.task_counter, 32, '0'))"
        mock.task_status[arn] = "RUNNING"
        return _json(Dict("tasks" => [Dict("taskArn" => arn, "lastStatus" => "PROVISIONING")],
                          "failures" => []))
    elseif operation == "StopTask"
        mock.task_status[params["task"]] = "STOPPED"
        return _json(Dict("task" => Dict("taskArn" => params["task"], "lastStatus" => "STOPPED")))
    elseif operation == "DescribeTasks"
        tasks = [Dict("taskArn" => t, "lastStatus" => get(mock.task_status, t, "STOPPED"))
                 for t in params["tasks"]]
        return _json(Dict("tasks" => tasks, "failures" => []))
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
