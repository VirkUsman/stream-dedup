-- Atomic dedup check-and-set plus per-key sequence tracking.
--
-- KEYS[1] event id key        d:<id>        string "partition:offset:status", TTL = window
-- KEYS[2] sequence state      s:<key>       hash {max, untracked}
-- KEYS[3] gap records         g:<key>       hash {missing seq -> detected at ms}
-- KEYS[4] gap index           gi:<part>     set of keys that currently have open gaps
-- ARGV: 1 window_ms, 2 seq, 3 partition, 4 offset, 5 now_ms, 6 seq_ttl_ms,
--       7 max_gap_track, 8 key
--
-- Returns {status, replayed}
--   status   new | gap | ooo | dup
--   replayed 1 when this exact (partition, offset) already wrote the entry, which is a
--            re-read after a crash and not a duplicate, so the caller emits it again.

local existing = redis.call('GET', KEYS[1])
if existing then
  local p, o, st = string.match(existing, '^(%d+):(%d+):(%a+)$')
  -- Sliding window: every sighting pushes the expiry forward, so a steady stream of
  -- retries of one id stays suppressed for as long as the retries keep coming.
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
  if p == ARGV[3] and o == ARGV[4] then
    return {st, 1}
  end
  return {'dup', 0}
end

local seq = tonumber(ARGV[2])
local status = 'new'
local max = redis.call('HGET', KEYS[2], 'max')
if not max then
  redis.call('HSET', KEYS[2], 'max', seq)
else
  max = tonumber(max)
  if seq == max + 1 then
    redis.call('HSET', KEYS[2], 'max', seq)
  elseif seq > max + 1 then
    status = 'gap'
    local missing = seq - 1 - max
    local tracked = math.min(missing, tonumber(ARGV[7]))
    for s = max + 1, max + tracked do
      redis.call('HSET', KEYS[3], s, ARGV[5])
    end
    if missing > tracked then
      redis.call('HINCRBY', KEYS[2], 'untracked', missing - tracked)
    end
    redis.call('HSET', KEYS[2], 'max', seq)
    redis.call('SADD', KEYS[4], ARGV[8])
    redis.call('PEXPIRE', KEYS[3], ARGV[6])
  else
    status = 'ooo'
    if redis.call('HDEL', KEYS[3], seq) == 1 and redis.call('HLEN', KEYS[3]) == 0 then
      redis.call('SREM', KEYS[4], ARGV[8])
    end
  end
end
redis.call('PEXPIRE', KEYS[2], ARGV[6])
redis.call('SET', KEYS[1], ARGV[3] .. ':' .. ARGV[4] .. ':' .. status, 'PX', ARGV[1])
return {status, 0}
