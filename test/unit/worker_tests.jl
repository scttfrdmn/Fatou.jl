@testset "worker.jl" begin

    worker_path = joinpath(pkgdir(Fatou), "src", "worker.jl")
    bucket = "burst-test-bucket"
    quietly(f) = redirect_stderr(f, devnull)

    # Load the container entrypoint into its own module, the way a test can:
    # no BURST_* variables are set and main() must not run.
    function load_worker()
        m = Module(:FatouWorkerUnderTest)
        Base.include(m, worker_path)
        m
    end

    @testset "loads without BURST_* variables and does not run main()" begin
        W = load_worker()
        @test isdefined(W, :run_task_mode)
        @test isdefined(W, :execute_task)
    end

    @testset "task mode: decodes a client task, writes .result then status done" begin
        W = load_worker()
        mock = MockAWS()
        sid = "jl-20261206-00c0ffee"
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0000.task",
                       serialize_task(x -> x^2, [1, 2, 3]))
        @test W.run_task_mode(mock_config(mock), bucket, sid, "task-0000") == true
        @test String(s3_object(mock, bucket, "sessions/$sid/tasks/task-0000.status")) == "done"
        @test deserialize_result(s3_object(mock, bucket, "sessions/$sid/tasks/task-0000.result")) == [1, 4, 9]
        puts =[c[3].key for c in calls(mock, "s3", "PutObject")]
        @test puts == ["sessions/$sid/tasks/task-0000.status",
                       "sessions/$sid/tasks/task-0000.result",
                       "sessions/$sid/tasks/task-0000.status"]
    end

    @testset "task mode: an exception writes .error and status failed, without exiting" begin
        W = load_worker()
        mock = MockAWS()
        sid = "jl-20261206-0000dead"
        put_s3_object!(mock, bucket, "sessions/$sid/tasks/task-0003.task",
                       serialize_task(x -> error("bad item $x"), [1, 2]))
        @test quietly(() -> W.run_task_mode(mock_config(mock), bucket, sid, "task-0003")) == false
        @test String(s3_object(mock, bucket, "sessions/$sid/tasks/task-0003.status")) == "failed"
        @test occursin("bad item 1", String(s3_object(mock, bucket, "sessions/$sid/tasks/task-0003.error")))
        @test s3_object(mock, bucket, "sessions/$sid/tasks/task-0003.result") === nothing
    end

    @testset "a fresh Julia process executes a task the client wrote" begin
        # In-process tests share the closure's type with the client; the
        # container does not. This runs worker.jl in a new process.
        dir = mktempdir()
        k = 7
        write(joinpath(dir, "in.task"), serialize_task(x -> x * k + 1, [1, 2, 3]))
        script = """
            include($(repr(worker_path)))
            write($(repr(joinpath(dir, "out.result"))), execute_task(read($(repr(joinpath(dir, "in.task"))))))
            """
        cmd = `$(Base.julia_cmd()) --startup-file=no --project=$(Base.active_project()) -e $script`
        out = IOBuffer()
        ok = success(pipeline(ignorestatus(cmd); stdout=out, stderr=out))
        ok || println(String(take!(out)))
        @test ok
        @test deserialize_result(read(joinpath(dir, "out.result"))) == [8, 15, 22]
        rm(dir; recursive=true, force=true)
    end

    @testset "run! end to end with worker.jl as the ECS task" begin
        W = load_worker()
        container_env(params) = Dict(e["name"] => e["value"]
                                     for e in params["overrides"]["containerOverrides"][1]["environment"])
        mock = MockAWS(on_run_task = (mock, params) -> begin
            env = container_env(params)
            quietly(() -> W.run_task_mode(mock_config(mock), env["BURST_S3_BUCKET"],
                                          env["BURST_SESSION_ID"], env["BURST_TASK_ID"]))
        end)
        cfg = Config(region="us-east-1", s3_bucket=bucket, ecs_cluster="burst-cluster",
                     ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
                     execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
                     task_role_arn="arn:aws:iam::123456789012:role/burst-task-role")
        session = Session(cfg=cfg, workers=4, aws_config=mock_config(mock))
        offset = 100
        results = quietly(() -> run!(session, collect(1:10), x -> x + offset, "img:tag"))
        @test results == collect(101:110)

        # One item failing fails its chunk; with on_error the other chunks'
        # results stay at their positions.
        results = quietly(() -> run!(session, collect(1:8), x -> x == 3 ? error("three") : x, "img:tag";
                                     on_error = e -> -1))
        @test results == [1, 2, -1, -1, 5, 6, 7, 8]
    end

end
