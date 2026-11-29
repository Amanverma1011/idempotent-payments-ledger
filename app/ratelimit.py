import logging
from dataclasses import dataclass
from typing import Any, cast

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.metrics import RATE_LIMITER_ERRORS

logger = logging.getLogger(__name__)

# Token bucket evaluated atomically inside Redis. Uses the Redis server clock (TIME) so that
# API replicas with skewed clocks still share one consistent bucket per client.
TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1]) or capacity
local ts = tonumber(state[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)
local allowed = 0
local retry_after = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  retry_after = (1 - tokens) / rate
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, math.ceil(capacity / rate * 1000) + 1000)
return {allowed, tostring(tokens), tostring(retry_after)}
"""


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    remaining: int
    retry_after: float


class TokenBucketLimiter:
    def __init__(self, redis: Redis, capacity: int, refill_per_sec: float) -> None:
        self._redis = redis
        self._capacity = capacity
        self._rate = refill_per_sec
        self._script = redis.register_script(TOKEN_BUCKET_LUA)

    async def check(self, client_id: str) -> RateDecision:
        try:
            raw = cast(
                list[Any],
                await self._script(keys=[f"rl:{client_id}"], args=[self._capacity, self._rate]),
            )
        except RedisError:
            # Fail open: a cache outage must not take down money movement. Postgres row locks
            # and the CHECK constraint still protect correctness; we only lose throttling.
            RATE_LIMITER_ERRORS.inc()
            logger.warning("rate limiter unavailable, failing open", exc_info=True)
            return RateDecision(True, self._capacity, 0.0)
        return RateDecision(bool(int(raw[0])), int(float(raw[1])), float(raw[2]))
