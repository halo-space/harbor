-- Admission and response feedback use the same Redis clock, across Workers.
local key = KEYS[1]
local maximum, minimum, idle = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local clock = redis.call("TIME")
local now = tonumber(clock[1]) * 1000000 + tonumber(clock[2])
local limit = 9007199254740991
local feedback = ARGV[4] ~= nil

if math.ceil(1000000 / minimum) > limit - now then
    return { "RANGE", 0, 0 }
end

local function integer(value)
    return value and value >= 0 and value <= limit and value % 1 == 0
end

local function micros(value)
    return string.format("%.0f", value)
end

local stored = redis.call("HMGET", key, "next", "max_qps", "min_qps", "qps",
    "round", "since", "successes", "created", "interval")
local next_at, rate, round, since, successes, created = now, maximum, 0, now, 0, now
if stored[2] then
    next_at, rate, round = tonumber(stored[1]), tonumber(stored[4]), tonumber(stored[5])
    since, successes, created = tonumber(stored[6]), tonumber(stored[7]), tonumber(stored[8])
    local upper, lower = tonumber(stored[2]), tonumber(stored[3])
    if not integer(next_at) or not integer(round) or not integer(since)
        or not integer(successes) or not integer(created) or not upper or not lower
        or lower <= 0 or not rate or rate < lower or rate > upper then
        return { "CORRUPT", 0, 0 }
    end
    if feedback and tonumber(ARGV[5]) < created then
        return { "OK", 0, 0 }
    end
    if upper ~= maximum or lower ~= minimum then
        return { "CONFLICT", 0, 0 }
    end
elseif feedback then
    -- The group was evicted or replaced while the request was in flight.
    return { "OK", 0, 0 }
elseif stored[1] or stored[9] then
    if not integer(tonumber(stored[1])) or not integer(tonumber(stored[9])) then
        return { "CORRUPT", 0, 0 }
    end
    if tonumber(stored[1]) > now then
        return { "CONFLICT", 0, 0 }
    end
end

if not feedback then
    -- Never reserve ahead: another Worker can change the rate or pause us while we wait.
    if next_at > now then
        return { "WAIT", next_at - now, 0 }
    end
    next_at = now + math.ceil(1000000 / rate)
else
    local issued, sent, status, pause = tonumber(ARGV[4]), tonumber(ARGV[5]),
        tonumber(ARGV[6]), tonumber(ARGV[7])
    if status == 429 and issued == round then
        rate = math.max(minimum, rate / 2)
        round = round + 1
        successes = 0
        since = math.max(since, now)
        next_at = math.max(next_at, now + math.ceil(1000000 / rate))
    end
    -- Even an earlier round can extend a pause. It must never shorten one.
    if pause > 0 and pause <= limit - now and now + pause > since then
        since = now + pause
        next_at = math.max(next_at, since)
        successes = 0
    end
    if status >= 200 and status < 400 and issued == round and sent >= since and rate < maximum then
        successes = math.min(successes + 1, 3)
        if successes >= 3 and now - since >= 10000000 then
            rate = math.min(maximum, rate + maximum / 10)
            since, successes = now, 0
        end
    end
end

if not integer(next_at) or not integer(round) then
    return { "RANGE", 0, 0 }
end
redis.call("HSET", key, "max_qps", ARGV[1], "min_qps", ARGV[2],
    "qps", string.format("%.17g", rate), "round", micros(round),
    "since", micros(since), "successes", successes, "created", micros(created),
    "next", micros(next_at))
if stored[9] then
    redis.call("HDEL", key, "interval")
end
redis.call("PEXPIREAT", key, micros(math.ceil(math.max(next_at, now) / 1000) + idle))
return { "OK", round, now }
