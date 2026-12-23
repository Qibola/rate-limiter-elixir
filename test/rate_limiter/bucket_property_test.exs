defmodule RateLimiter.BucketPropertyTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias RateLimiter.Bucket

  # A bucket plus a list of requests, each a {wait_ms, cost} pair. Waits are
  # non-negative, so time only moves forward. Costs can exceed the capacity,
  # to exercise the :exceeds_capacity path too.
  defp bucket_and_requests do
    gen all(
          capacity <- integer(1..50),
          refill_rate <- integer(1..50),
          start <- integer(-1_000_000..1_000_000),
          requests <- list_of({integer(0..2_000), integer(1..60)}, max_length: 100)
        ) do
      {Bucket.new(capacity, refill_rate, start), start, requests}
    end
  end

  # Runs the requests in order and returns the bucket, the final time and
  # the {now, cost, result} of every request.
  defp run(bucket, start, requests) do
    {bucket, now, log} =
      Enum.reduce(requests, {bucket, start, []}, fn {wait, cost}, {bucket, now, log} ->
        now = now + wait
        {result, bucket} = take(bucket, now, cost)
        {bucket, now, [{now, cost, result} | log]}
      end)

    {bucket, now, Enum.reverse(log)}
  end

  defp take(bucket, now, cost) do
    case Bucket.take(bucket, now, cost) do
      {:ok, bucket} -> {:ok, bucket}
      {:error, reason, bucket} -> {{:error, reason}, bucket}
    end
  end

  property "tokens stay between zero and capacity" do
    check all({bucket, start, requests} <- bucket_and_requests()) do
      Enum.reduce(requests, {bucket, start}, fn {wait, cost}, {bucket, now} ->
        now = now + wait
        {_result, bucket} = take(bucket, now, cost)
        assert Bucket.tokens(bucket, now) in 0..bucket.capacity
        {bucket, now}
      end)
    end
  end

  property "never grants more than capacity plus what refilled" do
    check all({bucket, start, requests} <- bucket_and_requests()) do
      {_bucket, finish, log} = run(bucket, start, requests)

      granted = for {_now, cost, :ok} <- log, reduce: 0, do: (sum -> sum + cost)
      refilled = div((finish - start) * bucket.refill_rate, 1000)

      assert granted <= bucket.capacity + refilled
    end
  end

  property "a refused request takes nothing" do
    check all({bucket, start, requests} <- bucket_and_requests()) do
      Enum.reduce(requests, {bucket, start}, fn {wait, cost}, {bucket, now} ->
        now = now + wait

        case Bucket.take(bucket, now, cost) do
          {:ok, next} ->
            assert Bucket.tokens(next, now) == Bucket.tokens(bucket, now) - cost
            {next, now}

          {:error, _reason, next} ->
            assert Bucket.tokens(next, now) == Bucket.tokens(bucket, now)
            {next, now}
        end
      end)
    end
  end

  property "retry_after is exactly when the request would succeed" do
    check all({bucket, start, requests} <- bucket_and_requests()) do
      {bucket, now, _log} = run(bucket, start, requests)
      cost = bucket.capacity

      case Bucket.take(bucket, now, cost) do
        {:ok, _} ->
          :ok

        {:error, retry_after, bucket} ->
          assert {:error, _, _} = Bucket.take(bucket, now + retry_after - 1, cost)
          assert {:ok, _} = Bucket.take(bucket, now + retry_after, cost)
      end
    end
  end

  property "a clock that goes backwards earns nothing" do
    check all(
            {bucket, start, requests} <- bucket_and_requests(),
            back <- integer(1..10_000)
          ) do
      {bucket, now, _log} = run(bucket, start, requests)
      assert Bucket.refill(bucket, now - back) == bucket
      assert Bucket.tokens(bucket, now - back) == Bucket.tokens(bucket, bucket.updated_at)
    end
  end

  property "a cost above capacity is always refused" do
    check all(
            {bucket, start, requests} <- bucket_and_requests(),
            extra <- integer(1..100),
            later <- integer(0..10_000_000)
          ) do
      {bucket, now, _log} = run(bucket, start, requests)

      assert {:error, :exceeds_capacity, _} =
               Bucket.take(bucket, now + later, bucket.capacity + extra)
    end
  end
end
