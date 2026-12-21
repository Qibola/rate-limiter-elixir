defmodule RateLimiter.LimiterTest do
  use ExUnit.Case, async: true

  alias RateLimiter.Limiter

  # Each test gets its own limiter name and a fake clock, so tests can run
  # side by side and never sleep.
  setup do
    clock = start_supervised!({Agent, fn -> 0 end})
    name = :"limiter_#{System.unique_integer([:positive])}"
    %{name: name, clock: clock, read: fn -> Agent.get(clock, & &1) end}
  end

  defp start_limiter(%{name: name, read: read}, opts) do
    start_supervised!({Limiter, [name: name, clock: read] ++ opts})
    name
  end

  defp advance(clock, ms), do: Agent.update(clock, &(&1 + ms))

  test "limits each client separately", ctx do
    limiter = start_limiter(ctx, capacity: 2, refill_rate: 1)

    assert Limiter.take(limiter, "alice") == :ok
    assert Limiter.take(limiter, "alice") == :ok
    assert Limiter.take(limiter, "alice") == {:error, 1000}

    assert Limiter.take(limiter, "bob") == :ok
    assert Limiter.tokens(limiter, "bob") == 1
  end

  test "starts one process per client, on first use", ctx do
    limiter = start_limiter(ctx, capacity: 5, refill_rate: 1)

    assert Limiter.client_count(limiter) == 0
    assert Limiter.lookup(limiter, :carol) == :error
    assert Limiter.tokens(limiter, :carol) == 5
    assert Limiter.client_count(limiter) == 0

    Limiter.take(limiter, :carol)
    {:ok, pid} = Limiter.lookup(limiter, :carol)
    Limiter.take(limiter, :carol)
    assert Limiter.lookup(limiter, :carol) == {:ok, pid}

    Limiter.take(limiter, {:ip, {127, 0, 0, 1}})
    assert Limiter.client_count(limiter) == 2
  end

  test "passes the clock to every client's bucket", ctx do
    limiter = start_limiter(ctx, capacity: 3, refill_rate: 1)

    assert Limiter.take(limiter, "dave", 3) == :ok
    advance(ctx.clock, 2_000)
    assert Limiter.tokens(limiter, "dave") == 2
  end

  test "refuses a cost larger than the capacity", ctx do
    limiter = start_limiter(ctx, capacity: 2, refill_rate: 1)
    assert Limiter.take(limiter, "erin", 3) == {:error, :exceeds_capacity}
  end

  test "many first requests from one client share a single process", ctx do
    limiter = start_limiter(ctx, capacity: 10, refill_rate: 1)

    results =
      1..50
      |> Task.async_stream(fn _ -> Limiter.take(limiter, "frank") end)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.count(results, &(&1 == :ok)) == 10
    assert Limiter.client_count(limiter) == 1
  end

  test "a crashed client gets a fresh process on its next request", ctx do
    limiter = start_limiter(ctx, capacity: 1, refill_rate: 1)

    assert Limiter.take(limiter, "gina") == :ok
    {:ok, pid} = Limiter.lookup(limiter, "gina")
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}

    # The dead process is gone from the registry; the next request starts a new one.
    assert Limiter.lookup(limiter, "gina") == :error
    assert Limiter.take(limiter, "gina") == :ok
    assert {:ok, new_pid} = Limiter.lookup(limiter, "gina")
    assert new_pid != pid
  end

  test "rejects an invalid bucket at start-up", ctx do
    Process.flag(:trap_exit, true)
    assert {:error, _} = Limiter.start_link(name: ctx.name, capacity: 0, refill_rate: 1)
  end
end
