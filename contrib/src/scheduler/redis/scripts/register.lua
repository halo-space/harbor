local key = KEYS[1]
local worker_id = ARGV[1]
local host = ARGV[2]
local version = ARGV[3]
local modes = ARGV[4]
local concurrency = ARGV[5]
local claim_limit = ARGV[6]
local timeout = tonumber(ARGV[7])
local open_key = ARGV[8]

if not tonumber(claim_limit) or tonumber(claim_limit) <= 0 or not timeout or timeout <= 0
    or not open_key or open_key == '' then
    return {500, 'Worker registration input is invalid', '', 0}
end

local kind = redis.call('TYPE', key).ok
if kind ~= 'none' and kind ~= 'hash' then
    return {500, 'stored Worker has an invalid type', '', 0}
end

local time = redis.call('TIME')
local now_text = time[1] .. string.format('%03d', math.floor(tonumber(time[2]) / 1000))
local now = tonumber(now_text)
local token = redis.sha1hex(worker_id .. '\0' .. open_key)
if kind == 'hash' then
    local stored_token = redis.call('HGET', key, 'token')
    local offline_time = redis.call('HGET', key, 'offline_time')
    local last_heartbeat = redis.call('HGET', key, 'last_heartbeat')
    local previous_timeout = tonumber(redis.call('HGET', key, 'heartbeat_timeout'))
    if not stored_token or not offline_time or not tonumber(last_heartbeat)
        or not previous_timeout or previous_timeout <= 0 then
        return {500, 'stored Worker heartbeat policy is invalid', '', 0}
    end
    local online = offline_time == '' and now - tonumber(last_heartbeat) < previous_timeout
    if online and stored_token ~= token then
        return {100, 'worker_id is already online', '', 0}
    end
    if not online then
        -- The caller scans processing in bounded batches outside Lua. Only accept its
        -- result while the previous registration and heartbeat are still unchanged.
        local revision = redis.sha1hex(stored_token .. '\0' .. last_heartbeat .. '\0' .. offline_time)
        if not ARGV[9] then
            return {101, 'check processing requests', revision, 0}
        end
        if ARGV[9] ~= revision then
            return {100, 'Worker changed during registration; retry registration', '', 0}
        end
    end
    if stored_token == token then
        local stored = redis.call('HMGET', key,
            'worker_id', 'host', 'version', 'modes', 'concurrency', 'claim_limit',
            'heartbeat_timeout', 'last_heartbeat', 'offline_time', 'created_time')
        local stored_claim_limit = tonumber(stored[6])
        local stored_timeout = tonumber(stored[7])
        local stored_heartbeat = tonumber(stored[8])
        local stored_offline = stored[9] ~= '' and tonumber(stored[9]) or nil
        local stored_created = tonumber(stored[10])
        if stored[1] ~= worker_id or stored[2] ~= host or stored[3] ~= version
            or stored[4] ~= modes or stored[5] ~= concurrency or not stored_claim_limit
            or stored_claim_limit <= 0 or stored_claim_limit % 1 ~= 0
            or stored_timeout ~= timeout
            or not stored_heartbeat or stored_heartbeat < 0 or stored_heartbeat > now
            or stored[9] == false
            or (stored[9] ~= '' and (not stored_offline or stored_offline <= 0 or stored_offline > now))
            or not stored_created or stored_created <= 0 or stored_created > now then
            return {500, 'stored Worker does not match the registration replay', '', 0}
        end
        -- A registration replay must not retain obsolete Worker fields.
        redis.call('DEL', key)
        redis.call('HSET', key,
            'worker_id', worker_id,
            'host', host,
            'version', version,
            'modes', modes,
            'concurrency', concurrency,
            'claim_limit', stored[6],
            'heartbeat_timeout', timeout,
            'last_heartbeat', now_text,
            'token', token,
            'offline_time', '',
            'created_time', stored[10])
        return {200, 'success', token, stored_claim_limit}
    end
end

local previous_claim_limit = tonumber(redis.call('HGET', key, 'claim_limit'))
if kind == 'none' then
    previous_claim_limit = tonumber(claim_limit)
elseif not previous_claim_limit or previous_claim_limit <= 0 or previous_claim_limit % 1 ~= 0 then
    return {500, 'stored Worker claim_limit is invalid', '', 0}
end
redis.call('DEL', key)
redis.call('HSET', key,
    'worker_id', worker_id,
    'host', host,
    'version', version,
    'modes', modes,
    'concurrency', concurrency,
    'claim_limit', previous_claim_limit,
    'heartbeat_timeout', timeout,
    'last_heartbeat', now_text,
    'token', token,
    'offline_time', '',
    'created_time', now_text)

return {200, 'success', token, previous_claim_limit}
