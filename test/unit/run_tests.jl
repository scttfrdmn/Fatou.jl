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

    @testset "run! prints the contract's lines in order; 10 items on 6 workers is 6 chunks" begin
        mock = MockAWS(on_run_task=simulated_worker())
        session = Session(cfg=mock_session_config(), workers=6, cpu=1, memory_gb=2,
                          aws_config=mock_config(mock))
        path = tempname()
        results = open(path, "w") do io
            redirect_stderr(() -> run!(session, collect(1:10), x -> x + 1, "img:tag"), io)
        end
        lines = readlines(path)
        rm(path; force=true)
        @test results == collect(2:11)
        @test length(calls(mock, "ecs", "RunTask")) == 6
        # 6 × (1 vCPU × 0.04048 + 2 GB × 0.004445) = 0.29622 $/hour
        expected = [
            r"^🚀 Starting burst cluster with 6 workers$",
            r"^💰 Estimated cost: ~\$0\.30/hour$",
            r"^📊 Processing 10 items with 6 workers$",
            r"^📦 Created 6 chunks \(avg 1 items per chunk\)$",
            r"^🚀 Submitting tasks\.\.\.$",
            r"^✓ Submitted 6 tasks$",
            r"^⏳ Progress: 6/6 tasks \(\d+\.\ds elapsed\)$",
            r"^$",
            r"^✓ Completed in \d+\.\ds$",
            r"^💰 Actual cost: \$\d+\.\d\d$",
        ]
        @test length(lines) == length(expected)
        for (line, re) in zip(lines, expected)
            @test occursin(re, line)
        end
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

    # ── Session lifecycle: manifest, task definitions, ECS liveness ──────────

    session_id_of(mock) = only(unique(c[3]["startedBy"] for c in calls(mock, "ecs", "RunTask")))
    manifest_writes(mock) = [JSON3.read(m) for m in
                             s3_writes(mock, bucket, "sessions/$(session_id_of(mock))/manifest.json")]

    function run_session(items, fn; workers=3, timeout=30, mock)
        session = Session(cfg=mock_session_config(), workers=workers, timeout=timeout,
                          aws_config=mock_config(mock), env_hash="abc123")
        try
            quietly(() -> run!(session, items, fn, "img:tag"))
        catch e
            e
        end
    end

    @testset "manifest goes initializing → running → complete with counts and cost" begin
        mock = MockAWS(on_run_task=simulated_worker())
        @test run_session(collect(1:6), x -> x^2; mock=mock) == (1:6) .^ 2
        writes = manifest_writes(mock)
        @test [m[:status] for m in writes] == ["initializing", "running", "complete"]
        final = last(writes)
        @test final[:env_hash] == "abc123"
        @test final[:library_version] == string(Fatou.LIBRARY_VERSION)
        @test final[:tasks_complete] == 3 && final[:tasks_failed] == 0 && final[:workers_active] == 0
        @test final[:elapsed_seconds] >= 0 && final[:cost_actual] >= 0
        @test haskey(final, :created_at) && haskey(final, :updated_at)
        @test writes[2][:workers_active] == 3
        # Fatou.status reads the final manifest.
        st = Fatou.status(attach(session_id_of(mock); cfg=mock_session_config(), aws_config=mock_config(mock)))
        @test st.status == "complete" && st.tasks_complete == 3
    end

    @testset "manifest ends partial or failed when chunks fail" begin
        mock = MockAWS(on_run_task=simulated_worker(fail=[1]))
        @test run_session(collect(1:6), identity; mock=mock) isa BurstPartialError
        final = last(manifest_writes(mock))
        @test final[:status] == "partial" && final[:tasks_complete] == 2 && final[:tasks_failed] == 1

        mock = MockAWS(on_run_task=simulated_worker(fail=[0, 1]))
        @test run_session(collect(1:4), identity; workers=2, mock=mock) isa BurstPartialError
        @test last(manifest_writes(mock))[:status] == "failed"
    end

    @testset "tasks are started by the session; its task definition is deregistered" begin
        mock = MockAWS(on_run_task=simulated_worker())
        run_session(collect(1:3), identity; mock=mock)
        sid = session_id_of(mock)
        @test all(c[3]["startedBy"] == sid for c in calls(mock, "ecs", "RunTask"))
        arn = only(keys(mock.task_definitions))
        @test only(calls(mock, "ecs", "DeregisterTaskDefinition"))[3]["taskDefinition"] == arn
        @test mock.task_definitions[arn] == "INACTIVE"
    end

    @testset "RunTask failure mid-launch stops the started tasks and deregisters" begin
        worker = simulated_worker()
        mock = MockAWS(on_run_task=(m, p) -> container_env(p)["BURST_TASK_ID"] == "task-0002" ?
                                             "RESOURCE:CPU" : worker(m, p))
        err = run_session(collect(1:4), identity; workers=4, mock=mock)
        @test err isa BurstError && occursin("task-0002", err.message)
        started = collect(keys(mock.task_status))
        @test length(started) == 2
        @test sort([c[3]["task"] for c in calls(mock, "ecs", "StopTask")]) == sort(started)
        @test all(==("INACTIVE"), values(mock.task_definitions))
        @test last(manifest_writes(mock))[:status] == "failed"
    end

    @testset "a task that stops without a status fails its chunk with ECS's reason" begin
        worker = simulated_worker()
        mock = MockAWS(on_run_task=(m, p) -> container_env(p)["BURST_TASK_ID"] == "task-0001" ?
                                             (:stopped, "Essential container in task exited") : worker(m, p))
        t0 = time()
        err = run_session(collect(1:6), x -> 10x; mock=mock)
        @test time() - t0 < 20   # failed by the liveness check, not the 30 s timeout
        @test err isa BurstPartialError
        @test isequal(err.results, [10, 20, nothing, nothing, 50, 60])
        msg = err.errors[3].message
        @test occursin("ECS task stopped: Essential container in task exited", msg)
        @test !isempty(calls(mock, "ecs", "DescribeTasks"))
        @test last(manifest_writes(mock))[:status] == "partial"
    end

    @testset "stopped reason: container reason and exit code first, as aji words it" begin
        @test Fatou._stopped_reason(Dict("stoppedReason" => "Essential container in task exited",
            "containers" => [Dict("reason" => "OutOfMemoryError: Container killed due to memory usage",
                                  "exitCode" => 137)])) ==
              "ECS task stopped: OutOfMemoryError: Container killed due to memory usage (exit 137)"
        @test Fatou._stopped_reason(Dict("stoppedReason" => "", "stopCode" => "SpotInterruption",
                                         "containers" => [])) == "ECS task stopped: SpotInterruption"
        @test Fatou._stopped_reason(Dict()) == "ECS task stopped: no reason reported"
    end

    @testset "a task ECS has no record of yet is not failed" begin
        statuses = ["pending"]
        mock = MockAWS()
        @test Fatou._fail_stopped_tasks!(mock_config(mock), "burst-cluster", bucket, "jl-x",
                                         statuses, ["arn:aws:ecs:us-east-1:123456789012:task/c/gone"]) == 0
        @test statuses == ["pending"]
    end

    @testset "a worker that wrote done just before its task stopped is not failed" begin
        mock = MockAWS(on_run_task=(m, p) -> begin
            simulated_worker()(m, p)
            (:stopped, "Essential container in task exited")
        end)
        @test run_session(collect(1:3), identity; mock=mock) == [1, 2, 3]
    end

    @testset "no ecs:DescribeTasks: warn once, keep polling, timeout status has counts" begin
        worker = simulated_worker()
        mock = MockAWS(describe_tasks_error="AccessDeniedException",
                       on_run_task=(m, p) -> container_env(p)["BURST_TASK_ID"] == "task-0002" ?
                                             nothing : worker(m, p))
        session = Session(cfg=mock_session_config(), workers=3, timeout=3, aws_config=mock_config(mock))
        logger = Test.TestLogger()
        err = Base.CoreLogging.with_logger(logger) do
            try
                redirect_stdout(() -> run!(session, collect(1:3), identity, "img:tag"), devnull)
                nothing
            catch e
                e
            end
        end
        @test err isa BurstTimeoutError
        @test count(r -> r.level == Base.CoreLogging.Warn && occursin("ecs:DescribeTasks", r.message),
                    logger.logs) == 1
        @test length(calls(mock, "ecs", "DescribeTasks")) == 1
        @test err.status.tasks_complete == 2 && err.status.tasks_failed == 0 && err.status.workers_active == 1
        # A timeout leaves the tasks running for attach/collect!.
        @test isempty(calls(mock, "ecs", "StopTask"))
        @test last(manifest_writes(mock))[:status] == "running"
    end

    @testset "cleanup!(ds) stops tasks, deregisters and deletes every object" begin
        mock = MockAWS()   # tasks keep running and never write a status
        err = run_session(collect(1:4), identity; workers=2, timeout=0, mock=mock)
        @test err isa BurstTimeoutError
        sid = session_id_of(mock)
        @test length(s3_keys(mock, bucket)) == 3   # manifest + 2 .task
        put_s3_object!(mock, bucket, "sessions/other/manifest.json", "{}")

        quietly(() -> cleanup!(attach(sid; cfg=mock_session_config(), aws_config=mock_config(mock))))
        @test s3_keys(mock, bucket) == ["sessions/other/manifest.json"]
        @test all(==("STOPPED"), values(mock.task_status))
        @test all(==("INACTIVE"), values(mock.task_definitions))

        # One object left (ListObjectsV2 then parses <Contents> as a dict, not a list).
        put_s3_object!(mock, bucket, "sessions/$sid/manifest.json", "{}")
        quietly(() -> cleanup!(attach(sid; cfg=mock_session_config(), aws_config=mock_config(mock))))
        @test s3_keys(mock, bucket) == ["sessions/other/manifest.json"]
    end

    # ── Pre-flight checks, config defaults, Spot ──────────────────────────────

    # cloud_pmap with a config file holding `extra` and an image already in
    # ECR. Returns (result or exception, mock, stderr text).
    function cloud_pmap_with_config(f, items; extra=Dict(), mock=nothing, kwargs...)
        dir = mktempdir()
        path = joinpath(dir, "config.json")
        cfg = mock_session_config()
        write(path, JSON3.write(merge(Dict(
            "region" => cfg.region, "s3_bucket" => cfg.s3_bucket, "ecs_cluster" => cfg.ecs_cluster,
            "ecr_base_uri" => cfg.ecr_base_uri, "execution_role_arn" => cfg.execution_role_arn,
            "task_role_arn" => cfg.task_role_arn), extra)))
        _, env_hash = Fatou.capture_environment()
        mock = something(mock, MockAWS(images=["burst-workers-julia:$(env_hash)-amd64"],
                                       on_run_task=simulated_worker()))
        errlog = joinpath(dir, "stderr.txt")
        result = withenv("BURST_CONFIG_PATH" => path) do
            open(errlog, "w") do io
                redirect_stderr(io) do
                    try
                        cloud_pmap(f, items; aws_config=mock_config(mock), kwargs...)
                    catch e
                        e
                    end
                end
            end
        end
        text = read(errlog, String)
        rm(dir; recursive=true, force=true)
        result, mock, text
    end

    @testset "empty input: [] without reading the config or calling AWS" begin
        mock = MockAWS()
        result = withenv("BURST_CONFIG_PATH" => joinpath(mktempdir(), "missing.json")) do
            cloud_pmap(identity, []; aws_config=mock_config(mock))
        end
        @test result == [] && isempty(mock.calls)
        @test cloud_pmap(identity, 1:0; aws_config=mock_config(mock)) == []
        @test isempty(mock.calls)
    end

    @testset "max_cost rejection comes before the image check or any AWS call" begin
        mock = MockAWS()   # no image: reaching ensure_image would call ECR
        err, mock, _ = cloud_pmap_with_config(identity, 1:4; mock=mock, max_cost=0.0001)
        @test err isa BurstCostLimitError
        @test isempty(mock.calls)
    end

    @testset "workers, cpu or memory below 1: ArgumentError before any AWS call" begin
        for kw in ((workers=0,), (cpu=0,), (memory="0GB",))
            mock = MockAWS()
            err, mock, _ = cloud_pmap_with_config(identity, 1:4; mock=mock, kw...)
            @test err isa ArgumentError
            @test isempty(mock.calls)
        end
    end

    @testset "a vCPU quota that fits no worker: BurstQuotaError, no AWS call" begin
        mock = MockAWS(on_run_task=simulated_worker())
        cfg = Config(mock_session_config(); fargate_quota_vcpu=1.0)
        session = Session(cfg=cfg, workers=3, cpu=2, aws_config=mock_config(mock))
        err = try
            quietly(() -> run!(session, [1, 2, 3], identity, "img:tag"))
        catch e
            e
        end
        @test err isa BurstQuotaError
        @test (err.requested_workers, err.actual_workers, err.quota_name, err.quota_value) ==
              (3, 0, "fargate_quota_vcpu", 1.0)
        @test isempty(mock.calls)
        # A quota that fits fewer workers still warns and uses that many.
        cfg = Config(mock_session_config(); fargate_quota_vcpu=4.0)
        session = Session(cfg=cfg, workers=3, cpu=2, aws_config=mock_config(mock))
        @test quietly(() -> run!(session, [1, 2, 3], identity, "img:tag")) == [1, 2, 3]
        @test length(calls(mock, "ecs", "RunTask")) == 2
    end

    @testset "config defaults reach the session; keywords override them" begin
        extra = Dict("default_workers" => 2, "default_cpu" => 2, "default_memory_gb" => 4,
                     "spot" => true, "cost_alert_threshold" => 0.001)
        result, mock, text = cloud_pmap_with_config(x -> x + 1, 1:6; extra=extra)
        @test result == collect(2:7)
        @test length(calls(mock, "ecs", "RunTask")) == 2
        taskdef = only(calls(mock, "ecs", "RegisterTaskDefinition"))[3]
        @test (taskdef["cpu"], taskdef["memory"]) == ("2048", "4096")
        run = first(calls(mock, "ecs", "RunTask"))[3]
        @test run["capacityProviderStrategy"] == [Dict("capacityProvider" => "FARGATE_SPOT", "weight" => 1)]
        @test occursin("alert threshold", text)
        @test last(manifest_writes(mock))[:spot] == true

        result, mock, text = cloud_pmap_with_config(x -> x + 1, 1:6; extra=extra,
                                                    workers=3, cpu=1, memory="2GB", spot=false,
                                                    cost_alert=1000.0)
        @test result == collect(2:7)
        @test length(calls(mock, "ecs", "RunTask")) == 3
        taskdef = only(calls(mock, "ecs", "RegisterTaskDefinition"))[3]
        @test (taskdef["cpu"], taskdef["memory"]) == ("1024", "2048")
        @test !occursin("alert threshold", text)

        # max_cost_per_job from the config; 0 there means no limit.
        err, mock, _ = cloud_pmap_with_config(identity, 1:4; extra=Dict("max_cost_per_job" => 0.0001),
                                              mock=MockAWS())
        @test err isa BurstCostLimitError && isempty(mock.calls)
        result, _, _ = cloud_pmap_with_config(identity, 1:4; extra=Dict("max_cost_per_job" => 0))
        @test result == [1, 2, 3, 4]
    end

    @testset "spot: FARGATE_SPOT capacity provider instead of a launch type" begin
        for spot in (false, true)
            mock = MockAWS(on_run_task=simulated_worker())
            session = Session(cfg=mock_session_config(), workers=2, spot=spot, aws_config=mock_config(mock))
            quietly(() -> run!(session, [1, 2], identity, "img:tag"))
            for (_, _, params) in calls(mock, "ecs", "RunTask")
                if spot
                    @test !haskey(params, "launchType")
                    @test params["capacityProviderStrategy"] ==
                          [Dict("capacityProvider" => "FARGATE_SPOT", "weight" => 1)]
                else
                    @test params["launchType"] == "FARGATE"
                    @test !haskey(params, "capacityProviderStrategy")
                end
                @test haskey(params, "networkConfiguration")
            end
        end
    end

end
