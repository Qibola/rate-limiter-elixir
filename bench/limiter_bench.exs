# A small benchmark with no dependencies. Run it from the repo root:
#
#     mix run bench/limiter_bench.exs
#
# It times three things: the pure bucket, one shared client process, and
# many clients called concurrently through RateLimiter.Limiter.

alias RateLimiter.{Bucket, Limiter}

defmodule Bench do
  def measure(label, ops, fun) do
    {micros, _} = :timer.tc(fun)
    per_sec = round(ops / max(micros, 1) * 1_000_000)
    per_op = Float.round(micros * 1000 / ops, 1)

    IO.puts(
      String.pad_trailing(label, 42) <>
        String.pad_leading("#{per_sec}", 12) <> " ops/s  " <> "#{per_op} ns/op"
    )
  end
end

ops = 200_000

Bench.measure("Bucket.take/3 (pure)", ops, fn ->
  Enum.reduce(1..ops, Bucket.new(1_000_000, 1_000_000, 0), fn now, bucket ->
    {:ok, bucket} = Bucket.take(bucket, now)
    bucket
  end)
end)

# A huge bucket so no request is refused and every call does the same work.
{:ok, _} =
  Limiter.start_link(
    name: :bench,
    capacity: 1_000_000_000,
    refill_rate: 1_000_000,
    cleanup_interval: :infinity
  )

Bench.measure("Limiter.take/2, one client", ops, fn ->
  for _ <- 1..ops, do: :ok = Limiter.take(:bench, "one")
end)

clients = 1_000
per_client = div(ops, clients)

Bench.measure("Limiter.take/2, #{clients} clients concurrently", ops, fn ->
  1..clients
  |> Task.async_stream(
    fn client -> for _ <- 1..per_client, do: :ok = Limiter.take(:bench, client) end,
    max_concurrency: System.schedulers_online() * 2,
    ordered: false
  )
  |> Stream.run()
end)

IO.puts("client processes: #{Limiter.client_count(:bench)}")
