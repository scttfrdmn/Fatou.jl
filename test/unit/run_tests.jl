@testset "run! against mocked AWS" begin

    bucket = "burst-test-bucket"

    function mock_session_config()
        Config(
            region="us-east-1",
            s3_bucket=bucket,
            ecs_cluster="burst-cluster",
            ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
            execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
            task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
            fargate_quota_vcpu=256.0,
        )
    end

    container_env(params) = Dict(e["name"] => e["value"]
                                 for e in params["overrides"]["containerOverrides"][1]["environment"])

    # A stand-in for the ECS worker: on RunTask, decode the chunk's .task with
    # Fatou's own codec, apply the function, and write .result and .status
    # "done" — or, for task indices in `fail`, .error and .status "failed".
    # (worker_tests.jl runs the real src/worker.jl.)
    function simulated_worker(; fail=Int[])
        (mock, params) -> begin
            env = container_env(params)
            prefix = "sessions/$(env["BURST_SESSION_ID"])/tasks/$(env["BURST_TASK_ID"])"
            index = parse(Int, last(split(env["BURST_TASK_ID"], '-')))
            if index in fail
                put_s3_object!(mock, env["BURST_S3_BUCKET"], "$prefix.error", "boom in chunk $index")
                put_s3_object!(mock, env["BURST_S3_BUCKET"], "$prefix.status", "failed")
                return
            end
            fn, items = deserialize_task(s3_object(mock, env["BURST_S3_BUCKET"], "$prefix.task"))
            put_s3_object!(mock, env["BURST_S3_BUCKET"], "$prefix.result",
                           serialize_result([Base.invokelatest(fn, x) for x in items]))
            put_s3_object!(mock, env["BURST_S3_BUCKET"], "$prefix.status", "done")
        end
    end

    quietly(f) = redirect_stderr(f, devnull)

    function run_mocked(items, fn; workers=3, on_error=nothing, mock=MockAWS(on_run_task=simulated_worker()))
        session = Session(cfg=mock_session_config(), workers=workers, cpu=1, memory_gb=2,
                          aws_config=mock_config(mock))
        result = quietly() do
            run!(session, items, fn, "123456789012.dkr.ecr.us-east-1.amazonaws.com/burst-workers-julia:abc";
                 on_error=on_error)
        end
        result, mock
    end

    @testset "all chunks done: every result, in input order" begin
        results, mock = run_mocked(collect(1:10), x -> x * 2)
        @test results == collect(2:2:20)
        @test length(calls(mock, "ecs", "RunTask")) == 3
    end

    @testset "results are downloaded before the task files are deleted" begin
        results, mock = run_mocked(collect(1:4), x -> x + 1; workers=2)
        @test results == [2, 3, 4, 5]
        ops = [(c[2], c[3].key) for c in calls(mock, "s3") if c[2] in ("GetObject", "DeleteObject")]
        last_result_get = findlast(op -> op[1] == "GetObject" && endswith(op[2], ".result"), ops)
        first_result_delete = findfirst(op -> op[1] == "DeleteObject" && endswith(op[2], ".result"), ops)
        @test last_result_get !== nothing && first_result_delete !== nothing
        @test last_result_get < first_result_delete
        # Task, result and status objects are gone; the manifest stays.
        @test length(s3_keys(mock, bucket)) == 1
        @test endswith(only(s3_keys(mock, bucket)), "/manifest.json")
    end

    @testset "registered task definition and default-VPC subnets go to RunTask" begin
        _, mock = run_mocked(collect(1:2), identity; workers=2)
        reg = only(calls(mock, "ecs", "RegisterTaskDefinition"))[3]
        @test startswith(reg["family"], "burst-jl-")
        @test reg["containerDefinitions"][1]["name"] == "burst-worker"
        for (_, _, params) in calls(mock, "ecs", "RunTask")
            @test params["taskDefinition"] isa String
            @test params["taskDefinition"] == "arn:aws:ecs:us-east-1:123456789012:task-definition/$(reg["family"]):1"
            @test params["cluster"] == "burst-cluster"
            vpc = params["networkConfiguration"]["awsvpcConfiguration"]
            @test vpc["subnets"] == ["subnet-0aaa", "subnet-0bbb"]
            @test vpc["assignPublicIp"] == "ENABLED"
        end
        @test [container_env(c[3])["BURST_TASK_ID"] for c in calls(mock, "ecs", "RunTask")] ==
              ["task-0000", "task-0001"]
    end

    @testset "no default VPC: BurstSetupError before any task starts" begin
        mock = MockAWS(default_vpc=nothing, default_subnets=String[], on_run_task=simulated_worker())
        @test_throws BurstSetupError run_mocked(collect(1:2), identity; mock=mock)
        @test isempty(calls(mock, "ecs", "RunTask"))
    end

    @testset "RunTask failure: BurstError naming the task and the ECS reason" begin
        mock = MockAWS(on_run_task = (mock, params) -> "RESOURCE:FARGATE")
        err = try
            run_mocked(collect(1:2), identity; mock=mock)
            nothing
        catch e
            e
        end
        @test err isa BurstError
        @test occursin("task-0000", err.message) && occursin("RESOURCE:FARGATE", err.message)
    end

    @testset "failed chunk: BurstPartialError has one entry per item" begin
        # 6 items on 3 workers: chunks [1,2] [3,4] [5,6]; the middle one fails.
        mock = MockAWS(on_run_task=simulated_worker(fail=[1]))
        err = try
            run_mocked(collect(1:6), x -> 10x; mock=mock)
            nothing
        catch e
            e
        end
        @test err isa BurstPartialError
        @test length(err.results) == 6
        @test length(err.errors) == 6
        @test isequal(err.results, [10, 20, nothing, nothing, 50, 60])
        @test [e === nothing for e in err.errors] == [true, true, false, false, true, true]
        @test err.errors[3] isa BurstError
        @test occursin("boom in chunk 1", err.errors[3].message)
        @test err.failed_count == 2
        @test err.success_count == 4
        # The session's task files are removed on this path too.
        @test length(s3_keys(mock, bucket)) == 1
    end

    @testset "on_error: called once per item of a failed chunk, results aligned" begin
        mock = MockAWS(on_run_task=simulated_worker(fail=[1]))
        seen = Any[]
        results, _ = run_mocked(collect(1:6), x -> 10x; mock=mock,
                                on_error = e -> (push!(seen, e); missing))
        @test length(results) == 6
        @test isequal(results, [10, 20, missing, missing, 50, 60])
        @test length(seen) == 2
        @test all(e -> e isa ErrorException && occursin("boom in chunk 1", e.msg), seen)
    end

    @testset "nothing as a successful result is counted as a success" begin
        mock = MockAWS(on_run_task=simulated_worker(fail=[0]))
        err = try
            run_mocked(collect(1:4), x -> nothing; workers=2, mock=mock)
            nothing
        catch e
            e
        end
        @test err isa BurstPartialError
        @test err.failed_count == 2
        @test err.success_count == 2
    end

    @testset "done chunk without a result object fails its items instead of vanishing" begin
        worker = simulated_worker()
        mock = MockAWS(on_run_task = (mock, params) -> begin
            worker(mock, params)
            env = container_env(params)
            if env["BURST_TASK_ID"] == "task-0001"
                delete!(mock.objects,
                        "$(bucket)/sessions/$(env["BURST_SESSION_ID"])/tasks/task-0001.result")
            end
        end)
        err = try
            run_mocked(collect(1:4), x -> x; workers=2, mock=mock)
            nothing
        catch e
            e
        end
        @test err isa BurstPartialError
        @test isequal(err.results, [1, 2, nothing, nothing])
        @test occursin("task-0001", err.errors[3].message)
    end

    @testset "timeout: BurstTimeoutError, task files stay for attach" begin
        mock = MockAWS()   # the workers never write a status
        session = Session(cfg=mock_session_config(), workers=2, timeout=0,
                          aws_config=mock_config(mock))
        err = try
            quietly(() -> run!(session, [1, 2], identity, "img:tag"))
            nothing
        catch e
            e
        end
        @test err isa BurstTimeoutError
        @test count(endswith(".task"), s3_keys(mock, bucket)) == 2
    end

    @testset "cloud_pmap with aws_config and an image already in ECR" begin
        dir = mktempdir()
        path = joinpath(dir, "config.json")
        cfg = mock_session_config()
        write(path, JSON3.write(Dict(
            "region" => cfg.region, "s3_bucket" => cfg.s3_bucket, "ecs_cluster" => cfg.ecs_cluster,
            "ecr_base_uri" => cfg.ecr_base_uri, "execution_role_arn" => cfg.execution_role_arn,
            "task_role_arn" => cfg.task_role_arn)))
        _, env_hash = Fatou.capture_environment()
        mock = MockAWS(images=["burst-workers-julia:$(env_hash)-amd64"], on_run_task=simulated_worker())
        results = withenv("BURST_CONFIG_PATH" => path) do
            quietly(() -> cloud_pmap(x -> x + 1, 1:5; workers=2, aws_config=mock_config(mock)))
        end
        @test results == collect(2:6)
        image = only(calls(mock, "ecs", "RegisterTaskDefinition"))[3]["containerDefinitions"][1]["image"]
        @test image == "$(cfg.ecr_base_uri)/burst-workers-julia:$(env_hash)-amd64"
        rm(dir; recursive=true, force=true)
    end

    @testset "collect!(ds) returns per-item results and errors" begin
        mock = MockAWS()
        cfg = mock_session_config()
        sid = "jl-20261206-0badc0de"
        put_s3_object!(mock, bucket, "sessions/$sid/manifest.json", JSON3.write(Dict(
            "session_id" => sid, "status" => "running", "chunk_count" => 2, "tasks_total" => 2,
            "cpu" => 1, "memory_gb" => 2, "workers_actual" => 2)))
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0000.task", serialize_task(identity, [1, 2]))
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0000.result", serialize_result([1, 2]))
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0000.status", "done")
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0001.task", serialize_task(identity, [3, 4, 5]))
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0001.error", "worker died")
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0001.status", "failed")

        ds = attach(sid; cfg=cfg, aws_config=mock_config(mock))
        err = try
            quietly(() -> collect!(ds))
            nothing
        catch e
            e
        end
        @test err isa BurstPartialError
        @test isequal(err.results, [1, 2, nothing, nothing, nothing])
        @test err.failed_count == 3
        @test err.success_count == 2

        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0001.result", serialize_result([3, 4, 5]))
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0001.status", "done")
        @test quietly(() -> collect!(ds)) == [1, 2, 3, 4, 5]
    end

end
