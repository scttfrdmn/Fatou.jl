# Architecture

This page describes how Fatou.jl implements the burst-core contract: S3 keys,
manifest, worker entrypoint, image build and config file. The contract itself
is on the burst-core
[architecture page](https://burst-core.dev/burst-core/architecture/).

## Source layout

| File | Contents |
|---|---|
| `src/Fatou.jl` | Module, exports, `cloud_pmap` |
| `src/session.jl` | `Session`, `run!`, polling, cleanup, `DetachedSession`, `attach`, `status`, `collect!`, `cleanup!` |
| `src/serialize.jl` | Task and result encoding |
| `src/worker.jl` | Container entrypoint; standalone, does not load Fatou.jl |
| `src/env.jl` | Environment hash, Dockerfile generation, `ensure_image` |
| `src/manager.jl` | `CloudManager`, `addcloudprocs` |
| `src/macro.jl` | `@cloud` |
| `src/config.jl` | `Config`, `load_config`, `save_config`, `validate_config` |
| `src/cost.jl` | Fargate rates, estimates, console output |
| `src/errors.jl` | Error types |
| `Dockerfile.worker` | Worker Dockerfile for manual development builds |

## Task-mode lifecycle

`cloud_pmap` and `run!` follow these steps, in this order:

1. **Image.** `cloud_pmap` calls `ensure_image(cfg)`, which returns
   `{ecr_base_uri}/burst-workers-julia:{env_hash}` and builds the image if ECR
   does not have it (see [Worker image](#worker-image)).
2. **Cost limit.** If `max_cost` is set, `estimate_cost(cpu, memory_gb, workers, 1.0)`
   (one hour at the requested size) is compared with it, and
   `BurstCostLimitError` is thrown if it is higher. No S3 or ECS call has been
   made yet.
3. **Quota cap.** The worker count becomes
   `min(workers, length(items))`, then at most
   `floor(fargate_quota_vcpu / cpu)` if `fargate_quota_vcpu > 0`. Lowering it
   prints the quota warning. Fatou.jl does not query AWS Service Quotas; the
   limit is the config value.
4. **Chunking.** `chunk_items` cuts the items into consecutive slices of
   `ceil(length(items) / n)` items, where `n` is the capped worker count. The
   last slice may be much shorter (10 items on 4 workers: 3, 3, 3 and 1), and
   there can be fewer chunks than workers (10 items on 6 workers: 5 chunks of
   2).
5. **Output.** The start, cost estimate, processing, chunk and (if over
   `cost_alert`) alert lines go to `stderr`.
6. **Manifest.** A session ID is generated and `manifest.json` is written.
7. **Tasks.** One `.task` object per chunk is uploaded, all before any worker
   starts.
8. **Launch.** One task definition is registered for the session, and
   `RunTask` is called once per chunk.
9. **Polling.** Every 2 seconds the client reads each chunk's `.status`
   object, counts `done` and `failed`, and prints a progress line, until the
   two add up to the chunk count or the timeout passes.
10. **Failures.** If any chunk failed, the client downloads the `.result` of
    each `done` chunk and the `.error` of each other chunk. Without
    `on_error` it throws `BurstPartialError` here, skipping steps 11 to 13, so
    the task files stay in S3. With `on_error` it builds the result vector,
    which is returned after steps 11 and 12.
11. **Cost.** The completion line and the actual cost line are printed. The
    actual cost is `estimate_cost(cpu, memory_gb, n, elapsed_hours)` with the
    capped worker count `n`.
12. **Cleanup.** For every chunk, the `.task`, `.result`, `.status` and
    `.error` keys are deleted, one `DeleteObject` call per key, ignoring
    errors. The manifest is kept.
13. **Results.** If step 10 did not already return, the `.result` objects are
    downloaded in parallel, decoded and concatenated in chunk order.

Steps 12 and 13 run in that order in `run!`, so in the all-succeeded path the
result downloads come after the result objects were deleted (see the warning
under [`cloud_pmap`](api.md#cloud_pmap)).

A timeout (step 9) throws `BurstTimeoutError` before steps 11 to 13, so the
ECS tasks keep running and the task files stay in S3 for
[`attach`](detached-sessions.md).

## S3 keys

All keys are in the bucket `s3_bucket` from the config file.

```text
sessions/{session_id}/manifest.json
sessions/{session_id}/tasks/{task_id}.task
sessions/{session_id}/tasks/{task_id}.result
sessions/{session_id}/tasks/{task_id}.status
sessions/{session_id}/tasks/{task_id}.error
```

| Key | Written by | Content |
|---|---|---|
| `manifest.json` | client, once | Session metadata (below) |
| `{task_id}.task` | client | Encoded function and chunk items |
| `{task_id}.status` | worker | `running`, then `done` or `failed` (plain text) |
| `{task_id}.result` | worker | Encoded `Vector` of `f(item)` for the chunk |
| `{task_id}.error` | worker, on failure | `showerror` text of the exception, with backtrace |

The client treats any `.status` other than `done` or `failed`, including a
missing object, as not finished.

- **Session ID:** `jl-{yyyymmdd}-{8 hex}`, from the UTC date and 4 random
  bytes, for example `jl-20260408-3f8a1b2c`.
- **Task ID:** `task-` plus the zero-based chunk index padded to 4 digits:
  `task-0000`, `task-0001`, ...

## Manifest

`run!` writes `manifest.json` once, before uploading tasks:

| Field | Value |
|---|---|
| `session_id` | The session ID |
| `language` | `"julia"` |
| `library_version` | `"0.1.0"` |
| `status` | `"initializing"` |
| `workers_requested` | The `workers` argument |
| `workers_actual` | Worker count after the quota cap |
| `cpu`, `memory_gb` | Per-worker size |
| `backend`, `spot`, `region` | From the call and config |
| `cost_estimate_per_hour` | Estimate at the requested worker count |
| `task_count`, `chunk_count`, `tasks_total` | All three are the number of chunks |
| `tasks_complete`, `tasks_failed`, `workers_active` | `0` |
| `cost_actual` | `0.0` |
| `created_at` | UTC time, `yyyy-mm-ddTHH:MM:SSZ` |

`status(ds)` and `collect!` read it back. Nothing in Fatou.jl rewrites it.

## Serialization

`.task` and `.result` objects use one of two encodings:

- **JLD2** (first choice). `.task` is `jldsave(io; fn=fn, items=items)` and
  `.result` is `jldsave(io; result=results)`.
- **Serialization stdlib** (fallback). If `jldsave` throws, the buffer is
  cleared and written as the byte `0xFF` followed by
  `Serialization.serialize` of `(fn, items)` or of the results.

Readers check the first byte: `0xFF` means the stdlib encoding, anything else
is read with JLD2's `load`. The function travels inside every `.task` object
together with its chunk.

## Worker entrypoint

The image runs
`julia --sysimage=/app/burst.so --project=/app worker.jl`. `worker.jl` loads
`Distributed`, `AWS` and `JLD2` from the image's project, and carries its own
copies of the decode and encode functions instead of loading Fatou.jl.

It reads these environment variables:

| Variable | Required | Use |
|---|---|---|
| `BURST_SESSION_ID` | yes | Session ID in S3 keys |
| `BURST_TASK_ID` | yes | Task ID in S3 keys |
| `BURST_S3_BUCKET` | yes | Bucket |
| `BURST_REGION` | no, default `us-east-1` | AWS region |
| `BURST_MODE` | no, default `task` | `task` or `worker` |

In task mode the worker:

1. writes `.status` = `running`;
2. downloads and decodes `.task`;
3. computes `[fn(item) for item in items]`;
4. uploads the encoded `.result`, then writes `.status` = `done`.

If steps 2 to 4 throw, it writes the error text to `.error`, sets `.status` to
`failed`, and exits with code 1. In worker mode it calls
`Distributed.start_worker` instead; see [Worker mode](worker-mode.md).

## ECS task definition and launch

`run!` registers one task definition per session:

| Setting | Value |
|---|---|
| `family` | `burst-{session_id}` |
| `taskRoleArn`, `executionRoleArn` | From the config file |
| `networkMode` | `awsvpc` |
| `requiresCompatibilities` | `["FARGATE"]` |
| `cpu`, `memory` | `cpu * 1024`, `memory_gb * 1024` |
| `runtimePlatform` | `cpuArchitecture` `ARM64` if `arch == "arm64"`, else `X86_64`; `LINUX` |
| Container | `burst-worker`, the `ensure_image` URI, `BURST_LANG=julia` |
| Logs | `awslogs` driver, group `/burst/workers`, stream prefix `burst`, `awslogs-create-group` `true` |

Each `RunTask` call sets `cluster` to `ecs_cluster`, `launchType` to
`uppercase(backend)`, and container overrides `BURST_SESSION_ID`,
`BURST_TASK_ID`, `BURST_S3_BUCKET`, `BURST_REGION`, `BURST_LANG=julia` and
`BURST_MODE=task`. For `fargate` it adds an `awsvpc` network configuration
with `assignPublicIp = ENABLED` and an empty `subnets` list.

## Worker image

`ensure_image(cfg)`:

1. Hashes the active project's `Manifest.toml` with SHA-256 and keeps the
   first 16 hex characters as `env_hash`. A change to the manifest gives a new
   tag and therefore a new image.
2. Asks ECR for `burst-workers-julia:{env_hash}`. Any error counts as "not
   found".
3. If not found, writes a generated `Dockerfile`, a `precompile.jl` (one
   `using` line per dependency in the active `Project.toml`) and a copy of
   `worker.jl` to a temporary directory, and runs
   `burst-core image build --lang julia --env-hash {env_hash} --build-dir {dir}`.

The generated Dockerfile starts from `julia:{major.minor}`, copies
`Project.toml` and `Manifest.toml`, runs `Pkg.instantiate()`, builds a
PackageCompiler sysimage `/app/burst.so` of the project's dependencies with
`precompile.jl` as the precompile script, copies `worker.jl`, and sets
`JULIA_NUM_THREADS=auto`. `Dockerfile.worker` in the repository root is a
hand-maintained version of the same steps with `JULIA_VERSION` and
`PACKAGES` build arguments, for manual builds.

Fatou.jl does not pass `--arch` to `burst-core image build`.

## Configuration

`load_config()` reads `BURST_CONFIG_PATH` if it is set and non-empty,
otherwise `~/.burst/config.json`, the file that `burst-core setup` writes.
Keys are snake_case, as in the shared format. Fatou.jl uses these fields:

| Field | Used for |
|---|---|
| `region` | AWS.jl config, log configuration, `BURST_REGION` |
| `s3_bucket` | Every S3 key |
| `ecs_cluster` | `RunTask` cluster |
| `ecr_base_uri` | Image URI |
| `execution_role_arn`, `task_role_arn` | Task definition |
| `fargate_quota_vcpu` | Worker cap (step 3); `0` disables it |

`default_cpu`, `default_memory_gb`, `default_workers`, `max_cost_per_job`,
`cost_alert_threshold`, `backend` and `spot` are read into `Config` and
written back by `save_config`, but no Fatou.jl call uses them.

AWS clients come from AWS.jl's `global_aws_config(region=cfg.region)`. The
integration test helpers note that AWS.jl does not read `AWS_ENDPOINT_URL`;
they redirect calls to the substrate emulator with a custom `AbstractAWSConfig`
and call the S3 layer directly.

## Differences from the contract

What the source does where the burst-core contract describes more:

| Contract | Fatou.jl |
|---|---|
| Manifest status updated to `complete` with final cost | Manifest written once, never updated |
| Manifest includes `env_hash` | Not written |
| Task definition deregistered after collection | Not deregistered |
| `chunk_count == workers_actual` | Can be lower; see step 4 |
| Config values are defaults for per-call options | Keyword defaults only; config defaults unused |
| `BurstQuotaError` when quota limits workers | Warning printed, worker count lowered, no error |
| Detached start returns a session ID | No detached start; IDs come from `BurstTimeoutError` or S3 |

Two facts about the image build path, from the source, that no test
exercises: the build directory holds only `Dockerfile`, `precompile.jl` and
`worker.jl`, while the generated Dockerfile copies `Project.toml` and
`Manifest.toml` from it; and the Julia version for the `FROM` line comes from
`_julia_version_minor()`, which reads `VERSION` inside the module, where that
name is `Fatou.VERSION` (the string `"0.1.0"`, which has no `major` field),
not `Base.VERSION`.

## Tests

The unit tests (`julia --project test/runtests.jl`) cover the error types,
config, cost, serialization, session IDs, chunking, the `CloudManager` fields
and the `@cloud` expansion. The integration tests
(`BURST_INTEGRATION_TEST=1`) start substrate, upload tasks, simulate workers
by writing `.result` and `.status` objects, and check `_count_statuses`,
ordering and `_cleanup_tasks!`. They do not call `cloud_pmap`, `run!` or ECS,
and no test builds an image or starts a container.
