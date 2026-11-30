-- Per-provider token bucket.
--
-- KEYS[1] bucket hash: fields "tokens", "last_ms"
-- ARGV[1] rate per second
-- ARGV[2] burst (bucket capacity)
-- ARGV[3] now in milliseconds
-- ARGV[4] ttl seconds for the key
--
-- Returns 0 when a token was granted, otherwise the milliseconds to wait.
--
-- This is Lua rather than a read-modify-write from Python because every
-- worker in the fleet shares one bucket. A non-atomic version overdraws
-- under exactly the concurrency the bucket exists to control.

local rate   = tonumber(ARGV[1])
local burst  = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local ttl    = tonumber(ARGV[4])

local state   = redis.call('HMGET', KEYS[1], 'tokens', 'last_ms')
local tokens  = tonumber(state[1])
local last_ms = tonumber(state[2])

if tokens == nil or last_ms == nil then
  tokens  = burst
  last_ms = now_ms
end

-- A penalty sets last_ms into the future; refill nothing until it passes.
local elapsed_ms = now_ms - last_ms
if elapsed_ms > 0 then
  tokens  = math.min(burst, tokens + (elapsed_ms / 1000.0) * rate)
  last_ms = now_ms
end

local wait_ms
if tokens >= 1.0 then
  tokens  = tokens - 1.0
  wait_ms = 0
else
  wait_ms = math.ceil(((1.0 - tokens) / rate) * 1000.0)
  if last_ms > now_ms then
    wait_ms = wait_ms + (last_ms - now_ms)
  end
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'last_ms', last_ms)
redis.call('EXPIRE', KEYS[1], ttl)

return wait_ms
