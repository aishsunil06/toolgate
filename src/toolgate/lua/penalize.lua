-- Extend a provider's penalty. Never shorten it.
--
-- KEYS[1] bucket hash
-- ARGV[1] the millisecond timestamp before which no refill may happen
-- ARGV[2] ttl seconds
--
-- Two workers can both be holding a 429 from the same provider, one
-- saying "wait an hour" and one saying "wait a second". The strictest
-- answer is the only safe one, so this takes the max rather than the
-- most recent. Taking the most recent would release the whole fleet
-- against an upstream that asked for an hour of quiet.

local until_ms = tonumber(ARGV[1])
local ttl      = tonumber(ARGV[2])

local current = tonumber(redis.call('HGET', KEYS[1], 'last_ms'))
if current ~= nil and current > until_ms then
  until_ms = current
end

redis.call('HSET', KEYS[1], 'tokens', 0, 'last_ms', until_ms)
redis.call('EXPIRE', KEYS[1], ttl)

return until_ms
