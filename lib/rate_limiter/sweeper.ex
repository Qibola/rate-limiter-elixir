defmodule RateLimiter.Sweeper do
  @moduledoc """
  Calls `RateLimiter.Limiter.sweep/1` every `:interval` milliseconds, so
  clients that have gone quiet don't keep a process forever.

  `RateLimiter.Limiter` starts one of these for you; you rarely need to
  start one yourself.

  ## Options

    * `:limiter` (required) - the name of the limiter to sweep
    * `:interval` (required) - milliseconds between sweeps
  """

  use GenServer

  alias RateLimiter.Limiter

  @doc """
  Starts a sweeper. See the module docs for options.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    limiter = Keyword.fetch!(opts, :limiter)
    GenServer.start_link(__MODULE__, opts, name: :"#{limiter}.Sweeper")
  end

  @impl true
  def init(opts) do
    state = %{
      limiter: Keyword.fetch!(opts, :limiter),
      interval: Keyword.fetch!(opts, :interval)
    }

    {:ok, schedule(state)}
  end

  @impl true
  def handle_info(:sweep, state) do
    Limiter.sweep(state.limiter)
    {:noreply, schedule(state)}
  end

  defp schedule(%{interval: interval} = state) do
    Process.send_after(self(), :sweep, interval)
    state
  end
end
