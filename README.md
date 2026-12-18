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

### One shared bucket in a process

`RateLimiter.Server` is a GenServer that owns one bucket, so many callers
can share it without overdrawing it. It reads the time from a `:clock`
function (by default `System.monotonic_time(:millisecond)`); tests pass a
fake clock instead of sleeping.

```elixir
alias RateLimiter.Server

{:ok, server} = Server.start_link(capacity: 2, refill_rate: 1)

Server.take(server)      #=> :ok
Server.take(server)      #=> :ok
Server.take(server)      #=> {:error, 1000}   # retry in 1 s
Server.take(server, 5)   #=> {:error, :exceeds_capacity}
Server.tokens(server)    #=> 0
```

Pass `name: :api` to register it, then call `Server.take(:api)`.

## Roadmap

- [x] Scaffold + pure token-bucket logic
- [x] GenServer wrapper
- [ ] Per-client processes with Registry and DynamicSupervisor
- [ ] Idle-process cleanup
- [ ] Property tests + benchmark + polish
