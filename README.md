# rate-limiter-elixir

A token-bucket rate limiter with one process per client, written in Elixir.
It is a learning project for Registry, DynamicSupervisor and property
tests with StreamData.

## Usage

The project has no dependencies yet. From the repo root:

```
mix test
```

### The token bucket

`RateLimiter.Bucket` is pure: every function takes the current time in
milliseconds, so the caller owns the clock and tests never sleep.

```elixir
alias RateLimiter.Bucket

# Holds up to 10 tokens and regains 2 per second.
bucket = Bucket.new(10, 2, 0)

{:ok, bucket} = Bucket.take(bucket, 0, 10)
Bucket.take(bucket, 0)
#=> {:error, 500, bucket}   # retry in 500 ms

{:ok, bucket} = Bucket.take(bucket, 500)
```

A refused request takes nothing. A cost larger than the capacity returns
`{:error, :exceeds_capacity, bucket}`, since waiting would never help.
Tokens are counted in thousandths internally, so slow refill rates stay
exact without floats, and a clock that goes backwards earns nothing.

## Roadmap

- [x] Scaffold + pure token-bucket logic
- [ ] GenServer wrapper
- [ ] Per-client processes with Registry and DynamicSupervisor
- [ ] Idle-process cleanup
- [ ] Property tests + benchmark + polish
