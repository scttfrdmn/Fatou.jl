@testset "cost" begin

    @testset "constants" begin
        @test FARGATE_VCPU_PER_HOUR ≈ 0.04048
        @test FARGATE_GB_PER_HOUR   ≈ 0.004445
    end

    @testset "estimate_cost_per_hour single worker" begin
        rate = estimate_cost_per_hour(1, 2, 1)
        @test rate ≈ FARGATE_VCPU_PER_HOUR + 2 * FARGATE_GB_PER_HOUR
    end

    @testset "estimate_cost_per_hour scales linearly with workers" begin
        single = estimate_cost_per_hour(1, 1, 1)
        ten    = estimate_cost_per_hour(1, 1, 10)
        @test ten ≈ single * 10
    end

    @testset "estimate_cost_per_hour zero workers" begin
        @test estimate_cost_per_hour(1, 2, 0) == 0.0
    end

    @testset "estimate_cost zero hours" begin
        @test estimate_cost(1, 2, 10, 0) == 0.0
    end

    @testset "estimate_cost one hour matches per_hour" begin
        @test estimate_cost(2, 4, 5, 1) ≈ estimate_cost_per_hour(2, 4, 5)
    end

    @testset "estimate_cost half hour" begin
        full = estimate_cost(1, 2, 3, 1)
        half = estimate_cost(1, 2, 3, 0.5)
        @test half ≈ full / 2
    end

    @testset "parse_memory_gb" begin
        @test parse_memory_gb("4GB") == 4
        @test parse_memory_gb("512MB") == 1
        @test parse_memory_gb("2048MB") == 2
        @test parse_memory_gb("4gb") == 4
        @test parse_memory_gb("2") == 2
    end

    @testset "print functions write to stderr" begin
        # Capture stderr via a temp file
        tmpfile = tempname()
        orig_stderr = stderr
        open(tmpfile, "w") do f
            redirect_stderr(f) do
                print_start(5)
                print_cost_estimate(1.2345)
                print_actual_cost(0.1)
            end
        end
        output = read(tmpfile, String)
        rm(tmpfile, force=true)
        @test occursin("5",      output)
        @test occursin("1.23",   output)
        @test occursin("0.10",   output)
    end

    # ARCHITECTURE.md "Cost Reporting Format" ("implement exactly"), with
    # aji's number formats (burst-core internal/cost/cost.go).
    function stderr_lines(f)
        path = tempname()
        open(path, "w") do io
            redirect_stderr(f, io)
        end
        lines = readlines(path)
        rm(path; force=true)
        lines
    end

    @testset "console lines match the contract and aji, character for character" begin
        @test stderr_lines(() -> print_start(1)) == ["🚀 Starting burst cluster with 1 workers"]
        @test stderr_lines(() -> print_start(50)) == ["🚀 Starting burst cluster with 50 workers"]
        @test stderr_lines(() -> print_cost_estimate(2.8)) == ["💰 Estimated cost: ~\$2.80/hour"]
        @test stderr_lines(() -> print_cost_estimate(0.14811)) == ["💰 Estimated cost: ~\$0.15/hour"]
        @test stderr_lines(() -> Fatou.print_processing(1, 1)) == ["📊 Processing 1 items with 1 workers"]
        @test stderr_lines(() -> Fatou.print_chunks(4, 2)) == ["📦 Created 4 chunks (avg 2 items per chunk)"]
        @test stderr_lines(() -> Fatou.print_submitting()) == ["🚀 Submitting tasks..."]
        @test stderr_lines(() -> Fatou.print_submitted(1)) == ["✓ Submitted 1 tasks"]
        @test stderr_lines(() -> Fatou.print_progress(42, 100, Fatou.format_duration(15.31))) ==
              ["⏳ Progress: 42/100 tasks (15.3s elapsed)"]
        @test stderr_lines(() -> Fatou.print_completed(Fatou.format_duration(124.5))) ==
              ["", "✓ Completed in 2m 4.5s"]
        @test stderr_lines(() -> print_actual_cost(1.234)) == ["💰 Actual cost: \$1.23"]
        @test stderr_lines(() -> print_actual_cost(0.0)) == ["💰 Actual cost: \$0.00"]
        @test stderr_lines(() -> Fatou.print_cost_alert(5.0)) ==
              ["⚠ Estimated cost exceeds alert threshold of \$5.00"]
        @test stderr_lines(() -> Fatou.print_quota_warning(100, 200, 16, 32)) == [
            "⚠ Requested 100 workers (200 vCPUs) but quota allows 16 workers (32 vCPUs)",
            "⚠ Using 16 workers instead. Request quota increase: https://console.aws.amazon.com/servicequotas/"]
    end

    @testset "format_duration: aji's formatDuration" begin
        @test Fatou.format_duration(0) == "0.0s"
        @test Fatou.format_duration(59.94) == "59.9s"
        @test Fatou.format_duration(60) == "1m 0.0s"
        @test Fatou.format_duration(3725.25) == "62m 5.2s"
    end

end
