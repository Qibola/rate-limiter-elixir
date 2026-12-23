defmodule RateLimiter do
  @moduledoc """
  A token-bucket rate limiter.

  The bucket logic lives in `RateLimiter.Bucket` as pure functions: every
  call takes the current time in milliseconds, so callers (and tests)
  control the clock and nothing has to sleep.

    * `RateLimiter.Bucket` - the pure token bucket
    * `RateLimiter.Server` - one bucket shared by many callers
    * `RateLimiter.Limiter` - one bucket process per client, started on
      demand and swept when idle
  """
end
