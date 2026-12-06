# Fatou.jl

Cloud bursting for Julia: `pmap()` on AWS ECS Fargate workers.

Fatou.jl applies a Julia function to every item of a collection on ECS Fargate
tasks and returns the results in input order. `cloud_pmap(f, items; workers=50)`
takes the place of `pmap(f, items)` from the `Distributed` standard library:
instead of running on local or cluster processes, the items are split into
chunks, written to S3, and processed by one Fargate task per chunk. A second
mode, `addcloudprocs(n)`, starts Fargate tasks as `Distributed` worker
processes, in the role of `addprocs(n)`; see [Worker mode](worker-mode.md).

## Install

Fatou.jl is installed from its GitHub URL. It is not in the Julia General
registry, where the name `Fatou` belongs to a different package.

```julia
using Pkg
Pkg.add(url="https://github.com/scttfrdmn/Fatou.jl")
```

[Installation](installation.md) lists the Julia version, the burst-core CLI
prerequisite and the one-time AWS setup.

## Quick example

```julia
using Fatou

results = cloud_pmap(x -> x^2, 1:1000, workers=50)
```

`results` is a `Vector` with one entry per item, in the order of `1:1000`. If a
chunk fails, `cloud_pmap` throws `BurstPartialError` unless you pass
`on_error`. The [Quickstart](quickstart.md) walks through options, failures,
timeouts and cost output.

## How it fits

Fatou.jl is the Julia client of [burst-core](https://burst-core.dev/).
`burst-core setup` creates the S3 bucket, IAM roles, ECR registry and ECS
cluster in your AWS account and writes `~/.burst/config.json`. Fatou.jl reads
that file, builds its worker image through `burst-core image build`, and runs
workers on ECS Fargate in your own AWS account. It writes the same S3 keys,
manifest and error types as the other burst libraries; the
[Architecture](architecture.md) page covers how.

Part of the [burst family](https://burst-core.dev/).
