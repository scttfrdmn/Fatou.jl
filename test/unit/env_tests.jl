@testset "worker image" begin

    quietly(f) = redirect_stderr(f, devnull)
    cfg = Config(region="us-east-1", s3_bucket="b",
                 ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
                 execution_role_arn="arn:exec", task_role_arn="arn:task")

    # A project directory as a user would have it.
    function sample_project(; manifest=true, path_dep=false)
        dir = mktempdir()
        write(joinpath(dir, "Project.toml"), """
            [deps]
            JSON3 = "0f8b85d8-7281-11e9-16c2-39a750bddbf1"
            Statistics = "10745b16-79ce-11e8-11f9-7d13ad32a3b2"
            """)
        if manifest
            write(joinpath(dir, "Manifest.toml"), """
                julia_version = "$(VERSION)"
                manifest_format = "2.0"

                [[deps.JSON3]]
                uuid = "0f8b85d8-7281-11e9-16c2-39a750bddbf1"
                version = "1.14.0"
                $(path_dep ? "path = \"/home/me/dev/JSON3\"" : "git-tree-sha1 = \"0000000000000000000000000000000000000000\"")
                """)
        end
        dir
    end

    @testset "_julia_version_minor reads Base.VERSION" begin
        @test Fatou._julia_version_minor() == "$(Base.VERSION.major).$(Base.VERSION.minor)"
    end

    @testset "LIBRARY_VERSION comes from Project.toml; VERSION is Base's" begin
        @test Fatou.LIBRARY_VERSION isa VersionNumber
        @test Fatou.LIBRARY_VERSION == pkgversion(Fatou)
        @test !isdefined(Fatou, :VERSION) || Fatou.VERSION === Base.VERSION
        m = Module(:UsesFatou)
        Core.eval(m, :(using Fatou))
        @test Core.eval(m, :VERSION) === Base.VERSION
    end

    @testset "build context holds every file the Dockerfile copies" begin
        project = sample_project()
        ctx = mktempdir()
        Fatou._write_build_context(ctx, project)
        @test sort(readdir(ctx)) ==
              sort(["Dockerfile", "Manifest.toml", "Project.toml", "precompile.jl", "sysimage.jl", "worker.jl"])
        @test read(joinpath(ctx, "Manifest.toml"), String) == read(joinpath(project, "Manifest.toml"), String)
        @test read(joinpath(ctx, "worker.jl"), String) == read(joinpath(pkgdir(Fatou), "src", "worker.jl"), String)

        dockerfile = read(joinpath(ctx, "Dockerfile"), String)
        for line in split(dockerfile, '\n')
            startswith(line, "COPY ") || continue
            for src in split(line)[2:end-1]
                @test isfile(joinpath(ctx, src))
            end
        end
        @test occursin("FROM julia:$(Fatou._julia_version_minor())\n", dockerfile)
        @test occursin("gcc", dockerfile)

        sysimage = read(joinpath(ctx, "sysimage.jl"), String)
        for pkg in ("JSON3", "Statistics", "AWS", "JLD2")
            @test occursin(":" * pkg, sysimage)
        end
        rm(project; recursive=true); rm(ctx; recursive=true)
    end

    @testset "Dockerfile has one instruction per logical line" begin
        # The bug was a multi-line RUN '...' string, which Docker reads as
        # unknown instructions ("unknown instruction: using").
        instructions = ("FROM", "RUN", "WORKDIR", "COPY", "ENV", "CMD", "ARG")
        continued = false
        for line in split(Fatou._generate_dockerfile("1.11"), '\n')
            stripped = strip(line)
            if !continued && !isempty(stripped) && !startswith(stripped, "#")
                @test first(split(stripped)) in instructions
            end
            continued = endswith(stripped, "\\")
        end
        # The RUN that adds the worker's packages is valid Julia.
        run_line = only(filter(l -> occursin("Pkg.instantiate", l), split(Fatou._generate_dockerfile("1.11"), '\n')))
        code = match(r"-e '(.*)'$", run_line).captures[1]
        @test Meta.parse(code) isa Expr
        @test occursin("\"AWS\"", code) && occursin("\"JLD2\"", code) && occursin("\"PackageCompiler\"", code)
        @test Meta.parse("begin\n" * Fatou._generate_sysimage_jl(["JSON3", "AWS"]) * "\nend") isa Expr
    end

    @testset "sysimage targets the arch's generic CPUs, not the build host's" begin
        # PackageCompiler's default cpu_target is "native": the build host's
        # CPU, which a Fargate task's CPU may not match.
        script = Fatou._generate_sysimage_jl(["AWS"])
        call = only(filter(ex -> Meta.isexpr(ex, :call) && ex.args[1] == :create_sysimage,
                           Meta.parse("begin\n" * script * "\nend").args))
        kw = Dict(a.args[1] => a.args[2] for a in call.args[2].args)
        @test kw[:cpu_target] == :(PackageCompiler.default_app_cpu_target())
    end

    @testset "no Manifest.toml: BurstSetupError" begin
        project = sample_project(manifest=false)
        @test_throws BurstSetupError Fatou._write_build_context(mktempdir(), project)
    end

    @testset "a package tracked by local path: BurstSetupError" begin
        project = sample_project(path_dep=true)
        err = try
            Fatou._write_build_context(mktempdir(), project)
            nothing
        catch e
            e
        end
        @test err isa BurstSetupError
        @test occursin("JSON3", err.cause)
    end

    # A fake `burst-core` on PATH that records its arguments and the build
    # context it was given.
    function with_fake_burst_core(f)
        bin = mktempdir()
        log = joinpath(bin, "calls.log")
        script = joinpath(bin, "burst-core")
        write(script, """
            #!/bin/sh
            echo "\$@" >> "$log"
            dir=""
            while [ \$# -gt 0 ]; do [ "\$1" = "--build-dir" ] && dir="\$2"; shift; done
            ls "\$dir" >> "$log"
            """)
        chmod(script, 0o755)
        try
            withenv(() -> f(log), "PATH" => bin * ":" * ENV["PATH"])
        finally
            rm(bin; recursive=true, force=true)
        end
    end

    _, env_hash = Fatou.capture_environment()

    @testset "image in ECR: no build, URI tagged {env_hash}-{arch}" begin
        for arch in ("amd64", "arm64")
            mock = MockAWS(images=["burst-workers-julia:$(env_hash)-$(arch)"])
            with_fake_burst_core() do log
                uri = Fatou.ensure_image(cfg; arch=arch, aws_config=mock_config(mock))
                @test uri == "$(cfg.ecr_base_uri)/burst-workers-julia:$(env_hash)-$(arch)"
                @test !isfile(log)
            end
            req = only(calls(mock, "ecr", "DescribeImages"))[3]
            @test req["repositoryName"] == "burst-workers-julia"
            @test req["imageIds"] == [Dict("imageTag" => "$(env_hash)-$(arch)")]
        end
    end

    # ensure_image builds the active project; make a sample project active.
    function with_active_project(f, dir)
        saved = Base.ACTIVE_PROJECT[]
        Base.ACTIVE_PROJECT[] = joinpath(dir, "Project.toml")
        try
            f()
        finally
            Base.ACTIVE_PROJECT[] = saved
        end
    end

    @testset "image missing: burst-core image build with --arch and a full context" begin
        project = sample_project()
        for arch in ("amd64", "arm64")
            mock = MockAWS()
            with_fake_burst_core() do log
                uri, env_hash = with_active_project(project) do
                    quietly(() -> Fatou.ensure_image(cfg; arch=arch, aws_config=mock_config(mock))),
                    Fatou.capture_environment()[2]
                end
                @test uri == "$(cfg.ecr_base_uri)/burst-workers-julia:$(env_hash)-$(arch)"
                lines = readlines(log)
                @test startswith(lines[1],
                    "image build --lang julia --env-hash $(env_hash)-$(arch) --arch $(arch) --build-dir ")
                @test sort(lines[2:end]) ==
                      sort(["Dockerfile", "Manifest.toml", "Project.toml", "precompile.jl", "sysimage.jl", "worker.jl"])
            end
        end
    end

    @testset "invalid arch: ArgumentError before any AWS call" begin
        mock = MockAWS()
        @test_throws ArgumentError Fatou.ensure_image(cfg; arch="x86", aws_config=mock_config(mock))
        @test isempty(mock.calls)
    end

    @testset "ECR errors other than not-found are raised, not treated as missing" begin
        mock = MockAWS(ecr_error="AccessDeniedException")
        with_fake_burst_core() do log
            err = try
                Fatou.ensure_image(cfg; aws_config=mock_config(mock))
                nothing
            catch e
                e
            end
            @test err isa AWS.AWSException
            @test err.code == "AccessDeniedException"
            @test !isfile(log)
        end
    end

end
