# Installation

## Requirements

| Requirement | Version or detail | Source |
|---|---|---|
| Julia | 1.10 or later 1.x | `[compat] julia = "1.10"` in `Project.toml` |
| burst-core CLI | on `PATH` | `ensure_image` runs `burst-core image build` |
| AWS account | set up once with `burst-core setup` | `load_config` reads `~/.burst/config.json` |
| AWS credentials | ECS, ECR, S3 and IAM permissions | used through AWS.jl's `global_aws_config` |

CI runs the unit tests on Julia 1.10 and 1.11.

Fatou.jl depends on these registered packages, with the compat bounds from
`Project.toml`:

| Package | Compat |
|---|---|
| AWS.jl | 1 |
| ClusterManagers.jl | 0.4 |
| HTTP.jl | 1 |
| JLD2.jl | 0.4 |
| JSON3.jl | 1 |
| PackageCompiler.jl | 2 |
| ProgressMeter.jl | 1 |

It also uses the standard libraries Dates, Distributed, Random, SHA,
Serialization, Sockets and TOML.

## Install Fatou.jl

Install from the GitHub URL:

```julia
using Pkg
Pkg.add(url="https://github.com/scttfrdmn/Fatou.jl")
```

Or, at the Julia REPL, in Pkg mode:

```julia
]add https://github.com/scttfrdmn/Fatou.jl
```

Then load it:

```julia
using Fatou
```

!!! note
    The package is not in the Julia General registry. General already has an
    unrelated package named `Fatou`, so `Pkg.add("Fatou")` installs that
    package, not this one. The naming question is tracked in
    [scttfrdmn/Fatou.jl#20](https://github.com/scttfrdmn/Fatou.jl/issues/20).

## Install the burst-core CLI

Fatou.jl does not build or push images itself. When the worker image for the
active environment is not in ECR, `ensure_image` runs
`burst-core image build --lang julia ...`, so the `burst-core` binary must be
on `PATH`. Install it as described on the burst-core
[installation page](https://burst-core.dev/installation/).

## Set up AWS

Run `burst-core setup` once per AWS account and region. It creates the shared
resources and writes `~/.burst/config.json`, which Fatou.jl reads. The steps
are on the burst-core [setup page](https://burst-core.dev/setup/).

To use a different config file, set `BURST_CONFIG_PATH` to its path before
calling Fatou.jl.

If no config file exists, `load_config()` returns built-in defaults with an
empty bucket, ECR URI and role ARNs, and `cloud_pmap` does not check them. To
fail early with a clear message, call the validator yourself:

```julia
using Fatou

Fatou.validate_config(Fatou.load_config())   # throws BurstSetupError if a required field is empty
```

The fields `cloud_pmap` and `addcloudprocs` use are listed under
[Configuration](architecture.md#configuration).
