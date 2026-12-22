defmodule RateLimiter.ServerTest do
  use ExUnit.Case, async: true

  alias RateLimiter.Server

  # A fake clock: an Agent holding the current time in milliseconds.
  defp fake_clock(start \\ 0) do
    clock = start_supervised!({Agent, fn -> start end})
    {clock, fn -> Agent.get(clock, & &1) end}
  end

  defp advance(clock, ms), do: Agent.update(clock, &(&1 + ms))

  defp start_server(opts) do
    {clock, read} = fake_clock()
    server = start_supervised!({Server, Keyword.put(opts, :clock, read)})
    {server, clock}
  end

  test "allows a burst up to capacity, then tells the caller when to retry" do
    {server, _clock} = start_server(capacity: 2, refill_rate: 4)
    assert Server.take(server) == :ok
    assert Server.take(server) == :ok
    assert Server.take(server) == {:error, 250}
    assert Server.tokens(server) == 0
  end

  test "refills as the clock moves forward" do
    {server, clock} = start_server(capacity: 5, refill_rate: 1)
    assert Server.take(server, 5) == :ok
    advance(clock, 3_000)
    assert Server.tokens(server) == 3
    assert Server.take(server, 3) == :ok
    assert Server.take(server) == {:error, 1000}
  end

  test "refuses a cost larger than the capacity" do
    {server, _clock} = start_server(capacity: 3, refill_rate: 1)
    assert Server.take(server, 4) == {:error, :exceeds_capacity}
    assert Server.tokens(server) == 3
  end

  test "serialises concurrent callers so the bucket is never overdrawn" do
    {server, _clock} = start_server(capacity: 10, refill_rate: 1)

    results =
      1..50
      |> Task.async_stream(fn _ -> Server.take(server) end)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.count(results, &(&1 == :ok)) == 10
  end

  test "stops itself only once its bucket is full again" do
    {server, clock} = start_server(capacity: 2, refill_rate: 1)
    ref = Process.monitor(server)

    assert Server.take(server) == :ok
    assert Server.stop_if_full(server) == :kept
    advance(clock, 999)
    assert Server.stop_if_full(server) == :kept

    advance(clock, 1)
    assert Server.stop_if_full(server) == :stopped
    assert_receive {:DOWN, ^ref, :process, ^server, :normal}
  end

  test "can be registered under a name" do
    {_clock, read} = fake_clock()
    start_supervised!({Server, capacity: 1, refill_rate: 1, clock: read, name: :named_bucket})
    assert Server.take(:named_bucket) == :ok
    assert {:error, _} = Server.take(:named_bucket)
  end

  test "uses the real monotonic clock by default" do
    server = start_supervised!({Server, capacity: 1, refill_rate: 1})
    assert Server.take(server) == :ok
  end

  test "requires capacity and refill_rate" do
    Process.flag(:trap_exit, true)
    assert {:error, {%KeyError{key: :capacity}, _}} = Server.start_link(refill_rate: 1)
  end
end
