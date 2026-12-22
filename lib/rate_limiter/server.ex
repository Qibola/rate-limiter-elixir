defmodule RateLimiter.Server do
  @moduledoc """
  A GenServer that owns one `RateLimiter.Bucket`.

  The process serialises requests, so many callers can share one bucket
  safely. It reads the time from a `:clock` function once per call and
  hands it to the pure bucket, so tests can pass a fake clock instead of
  sleeping.

  ## Options

    * `:capacity` (required) - the most tokens the bucket holds
    * `:refill_rate` (required) - tokens regained per second
    * `:clock` - a zero-arity function returning milliseconds; defaults to
      `System.monotonic_time(:millisecond)`
    * `:name` - an optional name to register the process under
  """

  use GenServer

  alias RateLimiter.Bucket

  @doc """
  Starts a server with a full bucket. See the module docs for options.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    gen_opts = if name, do: [name: name], else: []
    GenServer.start_link(__MODULE__, opts, gen_opts)
  end

  @doc """
  Tries to take `cost` tokens (default 1).

  Returns `:ok`, `{:error, retry_after_ms}` when the bucket is short, or
  `{:error, :exceeds_capacity}` when `cost` can never fit.
  """
  @spec take(GenServer.server(), pos_integer()) ::
          :ok | {:error, pos_integer()} | {:error, :exceeds_capacity}
  def take(server, cost \\ 1) when is_integer(cost) and cost > 0 do
    GenServer.call(server, {:take, cost})
  end

  @doc """
  Returns the whole tokens available now.
  """
  @spec tokens(GenServer.server()) :: non_neg_integer()
  def tokens(server), do: GenServer.call(server, :tokens)

  @doc """
  Stops the server if its bucket is full, since a full bucket holds no
  state worth keeping.

  Returns `:stopped` or `:kept`. The server checks and stops in one step,
  so a request can't slip in between the check and the stop.
  """
  @spec stop_if_full(GenServer.server()) :: :stopped | :kept
  def stop_if_full(server), do: GenServer.call(server, :stop_if_full)

  @impl true
  def init(opts) do
    capacity = Keyword.fetch!(opts, :capacity)
    refill_rate = Keyword.fetch!(opts, :refill_rate)
    clock = Keyword.get(opts, :clock, &default_clock/0)
    {:ok, %{bucket: Bucket.new(capacity, refill_rate, clock.()), clock: clock}}
  end

  @impl true
  def handle_call({:take, cost}, _from, %{bucket: bucket, clock: clock} = state) do
    case Bucket.take(bucket, clock.(), cost) do
      {:ok, bucket} -> {:reply, :ok, %{state | bucket: bucket}}
      {:error, reason, bucket} -> {:reply, {:error, reason}, %{state | bucket: bucket}}
    end
  end

  def handle_call(:tokens, _from, %{bucket: bucket, clock: clock} = state) do
    {:reply, Bucket.tokens(bucket, clock.()), state}
  end

  def handle_call(:stop_if_full, _from, %{bucket: bucket, clock: clock} = state) do
    if Bucket.full?(bucket, clock.()) do
      {:stop, :normal, :stopped, state}
    else
      {:reply, :kept, state}
    end
  end

  defp default_clock, do: System.monotonic_time(:millisecond)
end
