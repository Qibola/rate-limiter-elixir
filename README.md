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

### One process per client

`RateLimiter.Limiter` gives every client its own bucket. It is a small
supervisor holding a `Registry` (client id to process) and a
`DynamicSupervisor` that starts a `RateLimiter.Server` the first time a
client makes a request.

```elixir
alias RateLimiter.Limiter

{:ok, _} = Limiter.start_link(name: :api, capacity: 2, refill_rate: 1)

Limiter.take(:api, "alice")   #=> :ok
Limiter.take(:api, "alice")   #=> :ok
Limiter.take(:api, "alice")   #=> {:error, 1000}
Limiter.take(:api, "bob")     #=> :ok   # a separate bucket
Limiter.client_count(:api)    #=> 2
Limiter.tokens(:api, "carol") #=> 2     # no process started just to ask
```

Any term can be a client id, such as `{:ip, {127, 0, 0, 1}}`. Client
processes are `:temporary`: if one crashes, the client's next request
starts a fresh one. The `:clock` option is passed to every client's server.

### Idle-process cleanup

A client whose bucket has refilled to capacity holds nothing a fresh
process wouldn't, so the limiter stops it. Every `:cleanup_interval`
milliseconds (default `60_000`) a `RateLimiter.Sweeper` calls
`Limiter.sweep/1`, which asks each client's process to stop if its bucket
is full. The process checks and stops in one step, so a request arriving
mid-sweep is never lost; at worst it starts a new process.

```elixir
{:ok, _} = Limiter.start_link(name: :api, capacity: 2, refill_rate: 1)

Limiter.take(:api, "alice")   #=> :ok
# ...a second later alice's bucket is full again...
Limiter.sweep(:api)           #=> 1   # processes stopped
Limiter.client_count(:api)    #=> 0
```

Pass `cleanup_interval: :infinity` to turn the sweeps off. Tests call
`sweep/1` directly with a fake clock, so none of them sleep.

## Roadmap

- [x] Scaffold + pure token-bucket logic
- [x] GenServer wrapper
- [x] Per-client processes with Registry and DynamicSupervisor
- [x] Idle-process cleanup
- [ ] Property tests + benchmark + polish
