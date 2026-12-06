# Changelog

All notable changes to Fatou.jl are documented here.

## [Unreleased]

### Fixed

- `cloud_pmap` returns its results. `run!` deleted the task files before downloading the results, so a fully successful run returned `[]`; it now downloads first and deletes after, also when a chunk fails. A `done` chunk whose result is missing or unreadable fails its items instead of disappearing (#23).
- The worker runs tasks: `worker.jl` imports `Serialization` (every task uses it) and calls the decoded function with `Base.invokelatest`. It reads its `BURST_*` variables in `main()`, which only runs when the file is the program (#24).
- ECS tasks start: the task definition is registered with AWS.jl's `register_task_definition(containerDefinitions, family, params)`, `RunTask` gets the task definition ARN, and Fargate tasks get the default VPC's default subnets (as aji does; needs `ec2:DescribeVpcs` and `ec2:DescribeSubnets`). A missing default VPC raises `BurstSetupError`; a `RunTask` failure raises `BurstError` (#25).
- Worker images can be built. The build context now holds the active project's `Project.toml` and `Manifest.toml` (the Dockerfile copied them from an empty context), the sysimage step is a script instead of a multi-line `RUN` that Docker couldn't parse, the image adds `AWS`, `JLD2` and `PackageCompiler` to the project and installs `gcc` for PackageCompiler. A project without a `Manifest.toml`, or with a package tracked by local path, raises `BurstSetupError` before the build. ECR errors other than "image not found" are raised instead of triggering a rebuild (#28).
- `ensure_image` uses the running Julia's version for the image (`Fatou.VERSION` shadowed `Base.VERSION`), and `using Fatou` no longer makes `VERSION` undefined in your module (#27).
- `arch="arm64"` gets an arm64 image: `ensure_image` passes `--arch` to `burst-core image build` and tags images `{env_hash}-{arch}`, as aji does. Images tagged with the bare env hash are not reused, so each environment builds once more (#29).
- `BurstPartialError` and `on_error` work per item: `results` and `errors` have one entry per input item, a failed chunk gives each of its items its error, `on_error` is called once per failed item, and the counts are items, derived from `errors` (so a `nothing` result counts as a success). Applies to `collect!` too (#26).
- A worker that dies no longer hangs `cloud_pmap`. Each poll asks ECS (`DescribeTasks`) about unfinished chunks' tasks; a task that is `STOPPED` without a `done` or `failed` status gets `.error` (`ECS task stopped: <reason> (exit N)`, worded as aji does) and `.status` `failed`, so its items fail with that reason. Without `ecs:DescribeTasks` it warns once and relies on `timeout`. `BurstTimeoutError.status` has the real done, failed and running counts (#32).
- Sessions don't leak ECS resources: the task definition is deregistered when a run ends, and if launching fails partway, or polling fails other than by timeout (including an interrupt), the tasks already started are stopped and the task definition deregistered. Tasks are started with `startedBy` = session ID (#33).
- `cleanup!(ds)` works (it threw a `MethodError` reading the S3 listing). It deletes every object under the session's prefix, including the manifest, following continuation tokens, stops the session's running tasks (`ListTasks` by `startedBy`) and deregisters its task definitions (#34).
- The session manifest is kept up to date: `initializing` when written, `running` after launch, then `complete`, `partial` or `failed` with `tasks_complete`, `tasks_failed`, `workers_active`, `elapsed_seconds`, `cost_actual`, `env_hash` and `updated_at`, so `status(ds)` reports the session's state (#35).
- The checks that need no AWS call run first. `cloud_pmap` on empty input returns `[]` without reading the config or calling AWS. `max_cost`, and `workers`, `cpu` or `memory` below 1 (now an `ArgumentError`), are checked before the worker image is looked up or built. A vCPU quota too small for one worker raises `BurstQuotaError` instead of `InexactError` (#36).
- The defaults in `~/.burst/config.json` apply: `cloud_pmap`'s `workers`, `cpu`, `memory`, `backend`, `spot`, `max_cost` and `cost_alert` default to `default_workers`, `default_cpu`, `default_memory_gb`, `backend`, `spot`, `max_cost_per_job` and `cost_alert_threshold` (0 = no limit). A keyword you pass overrides them. `max_cost` and `cost_alert` accept any real number (#37).
- `spot=true` runs tasks on Fargate Spot: `RunTask` gets the `FARGATE_SPOT` capacity provider strategy instead of `launchType`, as aji does (#38).
- Chunking follows ARCHITECTURE.md and aji: `min(workers, n)` chunks of `n ÷ chunks` items, with the remainder in the last chunk. Before, slices of `ceil(n / workers)` items gave 10 items on 6 workers only 5 chunks, so `chunk_count` disagreed with `workers_actual` (#46).
- Console output matches the contract's lines exactly, with aji's formats. Dollars have two decimals (they had up to four). There are no singular forms ("1 workers", as aji prints). The average chunk size is an integer. The `🚀 Submitting tasks...` line was missing and is now printed. Durations print as `15.3s` / `2m 4.5s` (#46).

### Changed

- `Project.toml` says 0.2.0, the released version (it said 0.1.0), so `Fatou.LIBRARY_VERSION` and the manifests' `library_version` are 0.2.0 until the next release (#41).
- `Fatou.VERSION` is removed; `Fatou.LIBRARY_VERSION` is the package version as a `VersionNumber`, read from `Project.toml`, and is what manifests record as `library_version` (#27).

### Added

- `aws_config` keyword on `cloud_pmap`, `Fatou.Session` and `attach`: the AWS.jl config for every AWS call. Default `nothing` keeps using `global_aws_config(region=...)`.
- Unit tests run `run!`, `collect!` and `worker.jl` against an in-memory S3/ECS/ECR/EC2 (`test/mock_aws.jl`).

## [0.2.0] — 2026-06-07

`Project.toml` still said 0.1.0 when this was tagged, so manifests written by
0.2.0 record `library_version` 0.1.0 (#41). Entries are from the release notes.

### Added

- `cloud_pmap(f, items; on_error = e -> missing)`: tolerant mode, following stdlib `pmap`.
- CI integration tests against substrate and real AWS.

### Fixed

- The task definition is registered with CloudWatch logging and Graviton (arm64) support.
- Substrate integration: `SubstrateAWSConfig` for the AWS.jl endpoint override.
- `test/Project.toml` has the correct stdlib UUIDs; tests run with `Pkg.test()`.

## [0.1.0] — 2026-04-08

Initial release of Fatou.jl — the Julia member of the burst cloud-bursting library family.

### Added

**Task mode (`cloud_pmap` / `Session.run!`)**
- `cloud_pmap(f, items; workers, cpu, memory, backend, spot, max_cost, cost_alert, timeout, region)` — drop-in replacement for `pmap()` that runs on AWS ECS Fargate
- `Session` struct with 7-step AWS lifecycle (upload tasks → launch workers → poll S3 → download results → cleanup)
- `DetachedSession` / `attach()` for fire-and-forget workflows
- `SessionStatus` for polling long-running jobs

**Worker mode (`addcloudprocs` / `@cloud`)**
- `addcloudprocs(n; cpu, memory, backend, spot, region, timeout)` — launch Julia distributed workers on ECS that TCP-connect back to the client; compatible with `pmap()`, `@spawnat`, `@distributed`, Dagger.jl
- `CloudManager <: ClusterManager` — integrates with Julia's native distributed computing
- `@cloud workers=N cpu=2 begin ... end` — macro that wraps any distributed code with automatic worker lifecycle

**Serialization**
- JLD2.jl primary serialization for tasks and results (handles full Julia type system)
- `Serialization` stdlib fallback for closures that JLD2 cannot handle
- Automatic format detection via `0xFF` marker byte

**Cost management**
- Fargate pricing constants: `FARGATE_VCPU_PER_HOUR = 0.04048`, `FARGATE_GB_PER_HOUR = 0.004445`
- `estimate_cost_per_hour / estimate_cost` — pre-flight cost estimates
- `max_cost` / `cost_alert` options to abort or warn before incurring costs
- `BurstCostLimitError` thrown before any AWS calls when estimated cost exceeds limit

**Error types** — all `<: Exception` with `Base.showerror`:
- `BurstError` — general burst error
- `BurstPartialError` — some tasks failed (partial results returned)
- `BurstQuotaError` — Fargate vCPU quota reduced worker count
- `BurstCostLimitError` — job aborted due to cost limit
- `BurstTimeoutError` — polling timeout exceeded
- `BurstSetupError` — configuration / environment setup failed

**Configuration**
- `Config` struct with all AWS and cluster settings
- `load_config()` — reads `BURST_CONFIG_PATH` or `~/.burst/config.json`
- `save_config(cfg)` — writes with `0o600` permissions
- `validate_config(cfg)` — throws `BurstSetupError` for missing required fields

**Environment / image management**
- `capture_environment()` — reads active Julia project's `Manifest.toml`, computes SHA-256 hash
- `ensure_image(cfg)` — checks ECR for existing image; delegates to `burst-core image build` if not found
- `_generate_dockerfile()` — emits Dockerfile with `PackageCompiler.jl` sysimage step
- `_generate_precompile_jl()` — generates precompile script for `create_sysimage()`

**Infrastructure**
- `Dockerfile.worker` with `PackageCompiler.jl` sysimage build
- 118 unit tests (errors, config, cost, serialize, session, manager, macro)
- Substrate-based integration tests (`BURST_INTEGRATION_TEST=1`)
- Compatible with Julia 1.10+

### Session ID format
`jl-{yyyymmdd}-{random8hex}` — e.g. `jl-20260408-3f8a1b2c`

### S3 key schema
```
sessions/{session_id}/manifest.json
sessions/{session_id}/tasks/{task_id}.task
sessions/{session_id}/tasks/{task_id}.result
sessions/{session_id}/tasks/{task_id}.status
sessions/{session_id}/tasks/{task_id}.error
```

[Unreleased]: https://github.com/scttfrdmn/Fatou.jl/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/scttfrdmn/Fatou.jl/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/scttfrdmn/Fatou.jl/releases/tag/v0.1.0
