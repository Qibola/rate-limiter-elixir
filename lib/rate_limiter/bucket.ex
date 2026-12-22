defmodule RateLimiter.Bucket do
  @moduledoc """
  A pure token bucket.

  A bucket holds up to `capacity` tokens and refills at `refill_rate`
  tokens per second. Each request takes tokens; when there aren't enough,
  it is refused and told how long to wait.

  Every function takes `now`, a time in milliseconds from any clock that
  only moves forward (for example `System.monotonic_time(:millisecond)`).
  Nothing here reads the clock itself.

  Tokens are counted internally in thousandths, so refilling one
  millisecond at a time stays exact with integer maths.
  """

  @scale 1000

  @enforce_keys [:capacity, :refill_rate, :millitokens, :updated_at]
  defstruct [:capacity, :refill_rate, :millitokens, :updated_at]

  @type t :: %__MODULE__{
          capacity: pos_integer(),
          refill_rate: pos_integer(),
          millitokens: non_neg_integer(),
          updated_at: integer()
        }

  @doc """
  Creates a full bucket at time `now`.

  `capacity` is the most tokens the bucket can hold (the largest burst);
  `refill_rate` is how many tokens it regains per second.

      iex> bucket = RateLimiter.Bucket.new(10, 2, 0)
      iex> RateLimiter.Bucket.tokens(bucket, 0)
      10
  """
  @spec new(pos_integer(), pos_integer(), integer()) :: t()
  def new(capacity, refill_rate, now)
      when is_integer(capacity) and capacity > 0 and is_integer(refill_rate) and
             refill_rate > 0 and is_integer(now) do
    %__MODULE__{
      capacity: capacity,
      refill_rate: refill_rate,
      millitokens: capacity * @scale,
      updated_at: now
    }
  end

  @doc """
  Tries to take `cost` tokens (default 1) at time `now`.

  Returns `{:ok, bucket}` with the tokens removed, or
  `{:error, retry_after_ms, bucket}` when there aren't enough, where
  `retry_after_ms` is how long until the request would succeed. A refused
  request takes nothing. A `cost` above the capacity can never succeed and
  returns `{:error, :exceeds_capacity, bucket}`.

      iex> bucket = RateLimiter.Bucket.new(1, 2, 0)
      iex> {:ok, bucket} = RateLimiter.Bucket.take(bucket, 0)
      iex> {:error, retry_after, _bucket} = RateLimiter.Bucket.take(bucket, 0)
      iex> retry_after
      500
  """
  @spec take(t(), integer(), pos_integer()) ::
          {:ok, t()}
          | {:error, pos_integer(), t()}
          | {:error, :exceeds_capacity, t()}
  def take(bucket, now, cost \\ 1)

  def take(%__MODULE__{capacity: capacity} = bucket, now, cost)
      when is_integer(cost) and cost > capacity do
    {:error, :exceeds_capacity, refill(bucket, now)}
  end

  def take(%__MODULE__{} = bucket, now, cost) when is_integer(cost) and cost > 0 do
    bucket = refill(bucket, now)
    needed = cost * @scale

    if bucket.millitokens >= needed do
      {:ok, %{bucket | millitokens: bucket.millitokens - needed}}
    else
      {:error, ceil_div(needed - bucket.millitokens, bucket.refill_rate), bucket}
    end
  end

  @doc """
  Returns the whole tokens available at time `now`.

      iex> bucket = RateLimiter.Bucket.new(10, 1, 0)
      iex> {:ok, bucket} = RateLimiter.Bucket.take(bucket, 0, 10)
      iex> RateLimiter.Bucket.tokens(bucket, 2_500)
      2
  """
  @spec tokens(t(), integer()) :: non_neg_integer()
  def tokens(%__MODULE__{} = bucket, now) do
    div(refill(bucket, now).millitokens, @scale)
  end

  @doc """
  Returns true if the bucket is back to its full capacity at time `now`.

  A full bucket behaves exactly like a brand new one, so a process that
  holds only a full bucket can be stopped without losing anything.

      iex> bucket = RateLimiter.Bucket.new(2, 1, 0)
      iex> {:ok, bucket} = RateLimiter.Bucket.take(bucket, 0)
      iex> RateLimiter.Bucket.full?(bucket, 999)
      false
      iex> RateLimiter.Bucket.full?(bucket, 1_000)
      true
  """
  @spec full?(t(), integer()) :: boolean()
  def full?(%__MODULE__{} = bucket, now) do
    refill(bucket, now).millitokens == bucket.capacity * @scale
  end

  @doc """
  Brings the bucket up to time `now`, adding the tokens earned since it
  was last updated, up to its capacity.

  A `now` earlier than the last update adds nothing and leaves the
  bucket's time where it was, so a clock that jumps back can't be used to
  earn tokens twice.
  """
  @spec refill(t(), integer()) :: t()
  def refill(%__MODULE__{updated_at: updated_at} = bucket, now)
      when is_integer(now) and now <= updated_at do
    bucket
  end

  def refill(%__MODULE__{} = bucket, now) when is_integer(now) do
    earned = (now - bucket.updated_at) * bucket.refill_rate
    millitokens = min(bucket.millitokens + earned, bucket.capacity * @scale)
    %{bucket | millitokens: millitokens, updated_at: now}
  end

  defp ceil_div(a, b), do: div(a + b - 1, b)
end
