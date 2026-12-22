defmodule RateLimiter.Limiter do
  @moduledoc """
  A rate limiter that gives every client its own bucket process.

  A limiter is a small supervisor with two children:

    * a `Registry` that maps each client id to its `RateLimiter.Server`
    * a `DynamicSupervisor` that starts those servers on demand

  The first request from a client starts its server; later requests find
  it through the registry. Each client is limited separately, and one
  busy client never queues behind another.

  ## Options

    * `:name` (required) - an atom naming the limiter
    * `:capacity` (required) - the most tokens each client's bucket holds
    * `:refill_rate` (required) - tokens each client regains per second
    * `:clock` - a zero-arity function returning milliseconds, passed to
      every client's server; defaults to the monotonic clock
    * `:cleanup_interval` - milliseconds between sweeps that stop idle
      clients' processes (see `sweep/1`); defaults to `60_000`, and
      `:infinity` turns the sweeps off

  ## Idle clients

  A client whose bucket has refilled to capacity is idle: its process
  holds nothing a fresh one wouldn't. `sweep/1` stops those processes, and
  the limiter runs it every `:cleanup_interval` milliseconds, so memory
  follows the clients that are active now, not every client ever seen.
  A swept client's next request simply starts a new process.
  """

  use Supervisor

  alias RateLimiter.{Bucket, Server, Sweeper}

  @default_cleanup_interval 60_000

  @doc """
  Starts a limiter. See the module docs for options.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    Supervisor.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  Tries to take `cost` tokens (default 1) from `client`'s bucket,
  starting the client's process if this is its first request.

  Returns `:ok`, `{:error, retry_after_ms}` or
  `{:error, :exceeds_capacity}`, like `RateLimiter.Server.take/2`.
  """
  @spec take(atom(), term(), pos_integer()) ::
          :ok | {:error, pos_integer()} | {:error, :exceeds_capacity}
  def take(limiter, client, cost \\ 1) when is_integer(cost) and cost > 0 do
    take(limiter, client, cost, 1)
  end

  # A client's process can die, or be swept, between the lookup and the
  # call. Retry once, which starts a fresh process, rather than crash the
  # caller.
  defp take(limiter, client, cost, retries) do
    limiter
    |> ensure_started(client)
    |> Server.take(cost)
  catch
    :exit, {reason, _} when reason in [:noproc, :normal] and retries > 0 ->
      take(limiter, client, cost, retries - 1)
  end

  @doc """
  Returns the whole tokens `client` has now. A client that has never made
  a request has a full bucket, and no process is started to say so.
  """
  @spec tokens(atom(), term()) :: non_neg_integer()
  def tokens(limiter, client) do
    case lookup(limiter, client) do
      {:ok, pid} -> Server.tokens(pid)
      :error -> Keyword.fetch!(bucket_opts(limiter), :capacity)
    end
  end

  @doc """
  Returns the pid of `client`'s process, or `:error` if it has none.

  The registry forgets a dead process a moment after it dies, so a pid
  that is no longer alive counts as none.
  """
  @spec lookup(atom(), term()) :: {:ok, pid()} | :error
  def lookup(limiter, client) do
    case Registry.lookup(registry(limiter), client) do
      [{pid, _value}] -> if Process.alive?(pid), do: {:ok, pid}, else: :error
      [] -> :error
    end
  end

  @doc """
  Returns how many clients currently have a process.
  """
  @spec client_count(atom()) :: non_neg_integer()
  def client_count(limiter) do
    limiter
    |> registry()
    |> Registry.select([{{:_, :"$1", :_}, [], [:"$1"]}])
    |> Enum.count(&Process.alive?/1)
  end

  @doc """
  Stops the process of every client whose bucket is full again, and
  returns how many it stopped.

  Each process checks its own bucket and stops in one step, so a request
  arriving at the same moment is never lost: at worst it starts a fresh
  process. The limiter calls this every `:cleanup_interval` milliseconds;
  call it directly to sweep now.
  """
  @spec sweep(atom()) :: non_neg_integer()
  def sweep(limiter) do
    limiter
    |> supervisor()
    |> DynamicSupervisor.which_children()
    |> Enum.count(fn {_id, pid, _type, _modules} -> stop_if_full(pid) == :stopped end)
  end

  @impl true
  def init(opts) do
    name = Keyword.fetch!(opts, :name)
    capacity = Keyword.fetch!(opts, :capacity)
    refill_rate = Keyword.fetch!(opts, :refill_rate)

    # Fail at start-up, not on the first request, if the bucket is invalid.
    Bucket.new(capacity, refill_rate, 0)

    bucket_opts = [capacity: capacity, refill_rate: refill_rate] ++ Keyword.take(opts, [:clock])

    children =
      [
        {Registry, keys: :unique, name: registry(name), meta: [bucket_opts: bucket_opts]},
        {DynamicSupervisor, name: supervisor(name), strategy: :one_for_one}
      ] ++ sweeper(name, Keyword.get(opts, :cleanup_interval, @default_cleanup_interval))

    Supervisor.init(children, strategy: :rest_for_one)
  end

  defp sweeper(_name, :infinity), do: []

  defp sweeper(name, interval) when is_integer(interval) and interval > 0,
    do: [{Sweeper, limiter: name, interval: interval}]

  # Waits for a stopped process to be gone, so a sweep is finished when it
  # returns. A process that died on its own counts as not stopped.
  defp stop_if_full(pid) do
    ref = Process.monitor(pid)

    try do
      case Server.stop_if_full(pid) do
        :stopped ->
          receive do
            {:DOWN, ^ref, :process, ^pid, _reason} -> :stopped
          end

        :kept ->
          :kept
      end
    catch
      :exit, _reason -> :gone
    after
      Process.demonitor(ref, [:flush])
    end
  end

  defp ensure_started(limiter, client) do
    case lookup(limiter, client) do
      {:ok, pid} -> pid
      :error -> start_client(limiter, client)
    end
  end

  defp start_client(limiter, client) do
    opts = [{:name, {:via, Registry, {registry(limiter), client}}} | bucket_opts(limiter)]
    # :temporary: a client whose process dies simply gets a fresh one on its
    # next request. Restarting it here would race that request for the name.
    spec = Supervisor.child_spec({Server, opts}, restart: :temporary)

    case DynamicSupervisor.start_child(supervisor(limiter), spec) do
      {:ok, pid} -> pid
      # Another caller started this client first; use its process.
      {:error, {:already_started, pid}} -> pid
    end
  end

  defp bucket_opts(limiter) do
    {:ok, opts} = Registry.meta(registry(limiter), :bucket_opts)
    opts
  end

  defp registry(limiter), do: :"#{limiter}.Registry"
  defp supervisor(limiter), do: :"#{limiter}.ClientSupervisor"
end
