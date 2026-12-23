# rate-limiter-elixir

A token-bucket rate limiter with one process per client, written in Elixir.
It is a learning project for Registry, DynamicSupervisor and property
tests with StreamData.

## Usage

StreamData is the only dependency, and only for tests. From the repo root:

```
mix deps.get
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

### Property tests

`test/rate_limiter/bucket_property_test.exs` uses StreamData to run the
bucket through random request sequences (random capacity, refill rate,
start time, waits and costs) and checks what must always hold:

  * tokens stay between zero and capacity
  * over any run, the tokens granted never exceed the capacity plus what
    refilled in that time, which is the guarantee a rate limiter exists for
  * a refused request takes nothing
  * `retry_after` is exact: one millisecond earlier still fails, then it
    succeeds
  * a clock that goes backwards earns nothing
  * a cost above capacity is always refused

Because the bucket takes time as an argument, these run hundreds of
sequences in a fraction of a second with no sleeping.

## Benchmark

```
mix run bench/limiter_bench.exs
```

It has no dependencies; it times calls with `:timer.tc`. One run on an
Apple Silicon Mac gave roughly:

```
Bucket.take/3 (pure)                          22701476 ops/s  44.0 ns/op
Limiter.take/2, one client                      555619 ops/s  1799.8 ns/op
Limiter.take/2, 1000 clients concurrently       648506 ops/s  1542.0 ns/op
```

The pure bucket is cheap; nearly all the cost of `Limiter.take/2` is the
registry lookup and the `GenServer.call` round trip to the client process.

## Roadmap

- [x] Scaffold + pure token-bucket logic
- [x] GenServer wrapper
- [x] Per-client processes with Registry and DynamicSupervisor
- [x] Idle-process cleanup
- [x] Property tests + benchmark + polish
