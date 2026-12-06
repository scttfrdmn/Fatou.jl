"""
Fargate cost estimation and ARCHITECTURE.md-compliant console output.
All print functions write to stderr.
"""

using Printf

const FARGATE_VCPU_PER_HOUR = 0.04048
const FARGATE_GB_PER_HOUR   = 0.004445

function estimate_cost_per_hour(cpu::Number, memory_gb::Number, workers::Number) :: Float64
    workers * (cpu * FARGATE_VCPU_PER_HOUR + memory_gb * FARGATE_GB_PER_HOUR)
end

function estimate_cost(cpu::Number, memory_gb::Number, workers::Number, hours::Number) :: Float64
    estimate_cost_per_hour(cpu, memory_gb, workers) * hours
end

# The lines below are ARCHITECTURE.md's "Cost Reporting Format", worded and
# formatted as aji prints them (burst-core internal/cost): dollars with two
# decimals, counts without singular forms, the average chunk size as an
# integer, durations as "15.3s" or "2m 4.5s".

_usd(x::Real) = @sprintf("%.2f", x)

"""Elapsed time as aji's `formatDuration` writes it: `15.3s`, `2m 4.5s`."""
function format_duration(seconds::Real) :: String
    seconds < 60 && return @sprintf("%.1fs", seconds)
    mins = floor(Int, seconds / 60)
    @sprintf("%dm %.1fs", mins, seconds - 60 * mins)
end

print_start(workers::Int) = println(stderr, "🚀 Starting burst cluster with $workers workers")

print_cost_estimate(rate::Real) = println(stderr, "💰 Estimated cost: ~\$$(_usd(rate))/hour")

print_processing(total::Int, workers::Int) =
    println(stderr, "📊 Processing $total items with $workers workers")

print_chunks(chunks::Int, avg::Int) =
    println(stderr, "📦 Created $chunks chunks (avg $avg items per chunk)")

print_submitting() = println(stderr, "🚀 Submitting tasks...")

print_submitted(n::Int) = println(stderr, "✓ Submitted $n tasks")

print_progress(done::Int, total::Int, elapsed::String) =
    println(stderr, "⏳ Progress: $done/$total tasks ($elapsed elapsed)")

print_completed(elapsed::String) = println(stderr, "\n✓ Completed in $elapsed")

print_actual_cost(cost::Real) = println(stderr, "💰 Actual cost: \$$(_usd(cost))")

function print_quota_warning(req::Int, req_vcpu::Int, actual::Int, actual_vcpu::Int)
    println(stderr, "⚠ Requested $req workers ($req_vcpu vCPUs) but quota allows $actual workers ($actual_vcpu vCPUs)")
    println(stderr, "⚠ Using $actual workers instead. Request quota increase: https://console.aws.amazon.com/servicequotas/")
end

print_cost_alert(threshold::Real) =
    println(stderr, "⚠ Estimated cost exceeds alert threshold of \$$(_usd(threshold))")

function parse_memory_gb(memory::String) :: Int
    upper = uppercase(strip(memory))
    if endswith(upper, "GB")
        return round(Int, parse(Float64, upper[1:end-2]))
    elseif endswith(upper, "MB")
        mb = parse(Float64, upper[1:end-2])
        return max(1, ceil(Int, mb / 1024))
    else
        return round(Int, parse(Float64, memory))
    end
end
