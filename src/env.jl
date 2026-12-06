"""
Environment snapshot and worker image management for Fatou.jl.
Reads the active Julia project's Manifest.toml to capture the environment.
Builds Docker images with PackageCompiler.jl sysimage for cold-start performance.
"""

using SHA
using TOML
using AWS

function capture_environment() :: Tuple{String, String}
    # Find the active project's Manifest.toml
    project_dir = dirname(something(Base.active_project(), ""))
    manifest_path = joinpath(project_dir, "Manifest.toml")

    if !isfile(manifest_path)
        # No manifest — use empty content, hash of empty string
        return "", bytes2hex(sha256(""))
    end

    manifest_content = read(manifest_path, String)
    env_hash = bytes2hex(sha256(manifest_content))[1:16]
    return manifest_content, env_hash
end

function _julia_version_minor() :: String
    "$(Base.VERSION.major).$(Base.VERSION.minor)"
end

# Packages worker.jl loads besides standard libraries. The image project gets
# them (and PackageCompiler, for the sysimage) on top of the user's project.
const WORKER_PACKAGES = ["AWS", "JLD2"]

const SUPPORTED_ARCHS = ("amd64", "arm64")

function _get_project_packages(project_dir::AbstractString=_active_project_dir()) :: Vector{String}
    project_file = joinpath(project_dir, "Project.toml")
    isfile(project_file) || return String[]
    d = TOML.parsefile(project_file)
    sort!(collect(keys(get(d, "deps", Dict()))))
end

function _active_project_dir() :: String
    project = Base.active_project()
    project === nothing && throw(BurstSetupError(
        "image", "no active Julia project",
        "Activate the project the workers should run, e.g. `julia --project=.`"))
    dirname(project)
end

function _generate_dockerfile(julia_version::String) :: String
    # One instruction per line: Docker has no multi-line strings outside `\`.
    """
FROM julia:$(julia_version)
# PackageCompiler links the sysimage with a C compiler; the julia image has none.
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Project.toml Manifest.toml ./
RUN julia --project=/app -e 'using Pkg; Pkg.instantiate(); Pkg.add($(repr(vcat(WORKER_PACKAGES, "PackageCompiler")))); Pkg.precompile()'
COPY precompile.jl sysimage.jl ./
RUN julia --project=/app sysimage.jl
COPY worker.jl ./
ENV JULIA_NUM_THREADS=auto
CMD ["julia", "--sysimage=/app/burst.so", "--project=/app", "worker.jl"]
"""
end

function _generate_precompile_jl(packages::Vector{String}) :: String
    join(["using $p" for p in packages], "\n") * "\n"
end

# The sysimage is compiled on the build host but runs on whatever CPU Fargate
# gives the task, so it targets the architecture's generic CPU set (as
# PackageCompiler does for apps) instead of PackageCompiler's default,
# `native`. A native image fails to load on a CPU that lacks one of the build
# host's features ("Unable to find compatible target in system image"). The
# script runs in the image, so `Sys.ARCH` there is the image's architecture.
function _generate_sysimage_jl(packages::Vector{String}) :: String
    pkgs = join([":" * p for p in packages], ", ")
    """
using PackageCompiler
create_sysimage(Symbol[$(pkgs)];
    sysimage_path="/app/burst.so",
    precompile_execution_file="/app/precompile.jl",
    cpu_target=PackageCompiler.default_app_cpu_target())
"""
end

"""
    _write_build_context(dir, project_dir)

Writes everything the worker image build needs into `dir`: the generated
`Dockerfile`, the project's `Project.toml` and `Manifest.toml`, `worker.jl`,
`precompile.jl` and `sysimage.jl`. Throws `BurstSetupError` if the project has
no `Manifest.toml` or tracks a package by local path, which the image build
can't install.
"""
function _write_build_context(dir::AbstractString, project_dir::AbstractString) :: Nothing
    project_file = joinpath(project_dir, "Project.toml")
    manifest_file = joinpath(project_dir, "Manifest.toml")
    if !isfile(project_file) || !isfile(manifest_file)
        throw(BurstSetupError(
            "image", "no Project.toml and Manifest.toml in $(project_dir)",
            "Run `using Pkg; Pkg.instantiate()` in the project the workers should run"))
    end
    manifest = TOML.parsefile(manifest_file)
    entries = get(manifest, "deps", manifest)   # manifest format 2.0 nests entries under "deps"
    for (name, versions) in entries
        versions isa AbstractVector || continue
        for entry in versions
            if entry isa AbstractDict && haskey(entry, "path")
                throw(BurstSetupError(
                    "image", "package $(name) is tracked by local path ($(entry["path"]))",
                    "The worker image installs packages from registries or git; " *
                    "use `Pkg.add(url=...)` or a registered version of $(name)"))
            end
        end
    end

    packages = unique(vcat(_get_project_packages(project_dir), WORKER_PACKAGES))
    cp(project_file, joinpath(dir, "Project.toml"); force=true)
    cp(manifest_file, joinpath(dir, "Manifest.toml"); force=true)
    cp(joinpath(@__DIR__, "worker.jl"), joinpath(dir, "worker.jl"); force=true)
    write(joinpath(dir, "precompile.jl"), _generate_precompile_jl(packages))
    write(joinpath(dir, "sysimage.jl"), _generate_sysimage_jl(packages))
    write(joinpath(dir, "Dockerfile"), _generate_dockerfile(_julia_version_minor()))
    nothing
end

# ECR answers ImageNotFoundException / RepositoryNotFoundException for a
# missing image; anything else (credentials, network) is a real error.
function _image_exists(aws_config, repo_name::String, tag::String) :: Bool
    try
        ECR.describe_images(repo_name, Dict("imageIds" => [Dict("imageTag" => tag)]);
                            aws_config=aws_config)
        return true
    catch e
        if e isa AWS.AWSException && e.code in ("ImageNotFoundException", "RepositoryNotFoundException")
            return false
        end
        rethrow()
    end
end

"""
    ensure_image(cfg; arch="amd64", aws_config=nothing) -> String

Returns the ECR URI of the worker image for the active project and `arch`,
`{ecr_base_uri}/burst-workers-julia:{env_hash}-{arch}`, building and pushing it
with `burst-core image build` first if ECR doesn't have it. The tag carries the
architecture, as aji's do, so amd64 and arm64 images of one environment don't
collide.
"""
function ensure_image(cfg::Config; arch::String="amd64", aws_config=nothing) :: String
    arch in SUPPORTED_ARCHS ||
        throw(ArgumentError("arch must be \"amd64\" or \"arm64\", got $(repr(arch))"))
    _, env_hash = capture_environment()
    repo_name = "burst-workers-julia"
    tag = "$(env_hash)-$(arch)"
    ecr_uri = "$(cfg.ecr_base_uri)/$(repo_name):$(tag)"

    aws_config = _aws_config(cfg, aws_config)
    _image_exists(aws_config, repo_name, tag) && return ecr_uri

    project_dir = _active_project_dir()

    println(stderr, "📦 Building worker image with precompiled sysimage...")
    println(stderr, "   This takes 5-15 minutes for the first environment.")
    println(stderr, "   Subsequent runs with the same packages will be instant.")

    mktempdir() do tmp
        _write_build_context(tmp, project_dir)
        run(`burst-core image build --lang julia --env-hash $tag --arch $arch --build-dir $tmp`)
    end

    ecr_uri
end
