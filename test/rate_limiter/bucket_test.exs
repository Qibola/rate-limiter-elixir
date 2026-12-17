defmodule RateLimiter.BucketTest do
  use ExUnit.Case, async: true
  doctest RateLimiter.Bucket

  alias RateLimiter.Bucket

  describe "new/3" do
    test "starts full" do
      assert Bucket.tokens(Bucket.new(5, 1, 100), 100) == 5
    end

    test "rejects a zero capacity or refill rate" do
      assert_raise FunctionClauseError, fn -> Bucket.new(0, 1, 0) end
      assert_raise FunctionClauseError, fn -> Bucket.new(1, 0, 0) end
    end
  end

  describe "take/3" do
    test "allows a burst up to capacity, then refuses" do
      bucket = Bucket.new(3, 1, 0)
      {:ok, bucket} = Bucket.take(bucket, 0)
      {:ok, bucket} = Bucket.take(bucket, 0)
      {:ok, bucket} = Bucket.take(bucket, 0)
      assert {:error, 1000, ^bucket} = Bucket.take(bucket, 0)
    end

    test "takes a cost of several tokens at once" do
      {:ok, bucket} = Bucket.take(Bucket.new(10, 1, 0), 0, 7)
      assert Bucket.tokens(bucket, 0) == 3
      assert {:error, 2000, _} = Bucket.take(bucket, 0, 5)
    end

    test "a refused request takes nothing" do
      {:ok, bucket} = Bucket.take(Bucket.new(2, 1, 0), 0, 1)
      {:error, _, bucket} = Bucket.take(bucket, 0, 2)
      assert Bucket.tokens(bucket, 0) == 1
      {:ok, bucket} = Bucket.take(bucket, 0)
      assert Bucket.tokens(bucket, 0) == 0
      assert {:ok, _} = Bucket.take(bucket, 1000)
    end

    test "succeeds exactly when retry_after has passed" do
      bucket = Bucket.new(1, 3, 0)
      {:ok, bucket} = Bucket.take(bucket, 0)
      {:error, retry_after, bucket} = Bucket.take(bucket, 0)
      assert retry_after == 334
      assert {:error, 1, _} = Bucket.take(bucket, retry_after - 1)
      assert {:ok, _} = Bucket.take(bucket, retry_after)
    end

    test "a cost above capacity can never succeed" do
      bucket = Bucket.new(5, 1, 0)
      assert {:error, :exceeds_capacity, _} = Bucket.take(bucket, 1_000_000, 6)
    end
  end

  describe "refill/2" do
    test "earns refill_rate tokens per second" do
      {:ok, bucket} = Bucket.take(Bucket.new(10, 4, 0), 0, 10)
      assert Bucket.tokens(bucket, 250) == 1
      assert Bucket.tokens(bucket, 1000) == 4
    end

    test "never goes above capacity" do
      {:ok, bucket} = Bucket.take(Bucket.new(3, 100, 0), 0)
      assert Bucket.tokens(bucket, 60_000) == 3
    end

    test "keeps fractional progress between calls" do
      {:ok, bucket} = Bucket.take(Bucket.new(1, 1, 0), 0)
      bucket = Enum.reduce(1..999, bucket, &Bucket.refill(&2, &1))
      assert Bucket.tokens(bucket, 999) == 0
      assert Bucket.tokens(bucket, 1000) == 1
    end

    test "ignores a clock that goes backwards" do
      {:ok, bucket} = Bucket.take(Bucket.new(1, 1, 1000), 1000)
      assert Bucket.refill(bucket, 0) == bucket
      assert Bucket.tokens(bucket, 1999) == 0
      assert Bucket.tokens(bucket, 2000) == 1
    end
  end
end
