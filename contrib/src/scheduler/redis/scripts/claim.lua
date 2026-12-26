local prefix = ARGV[1]
local limit = tonumber(ARGV[2])
local worker_id = ARGV[3]
local requested_modes = cjson.decode(ARGV[4])
local supported = {}
for _, mode in ipairs(requested_modes) do supported[mode] = true end
local modes = {}
for _, mode in ipairs({'http', 'browser'}) do
    if supported[mode] then table.insert(modes, mode) end
end
local cursors = {
    http = {revision = ARGV[5] or '', member = ARGV[6] or ''},
    browser = {revision = ARGV[7] or '', member = ARGV[8] or ''}
}

local MAX_I64 = '9223372036854775807'
local MAX_SEQUENCE = '99999999999999999999999999999999'
local MAX_REQUEUES = 128
local MAX_PROMOTION = 128
local MAX_INSPECTION = 128
local MAX_SELECTION = 128
local MAX_CURSOR_INSPECTION = 128
local MAX_PROCESSING_INSPECTION = math.floor(MAX_INSPECTION / 2)

local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local now_text = time[1] .. string.format('%03d', math.floor(tonumber(time[2]) / 1000))

local function storage_type(key)
    return redis.call('TYPE', key).ok
end

local worker_kind = storage_type(KEYS[3])
if worker_kind == 'none' then return redis.error_reply('WORKER_NOT_FOUND') end
if worker_kind ~= 'hash' then return redis.error_reply('CORRUPT_WORKER_TYPE') end
if redis.call('HGET', KEYS[3], 'worker_id') ~= worker_id then
    return redis.error_reply('WORKER_ID_MISMATCH')
end

local worker_host = redis.call('HGET', KEYS[3], 'host')
local worker_version = redis.call('HGET', KEYS[3], 'version')
local worker_modes = redis.call('HGET', KEYS[3], 'modes')
local worker_concurrency_text = redis.call('HGET', KEYS[3], 'concurrency')
local worker_limit_text = redis.call('HGET', KEYS[3], 'limit')
local registration_token = redis.call('HGET', KEYS[3], 'token')
if registration_token and registration_token ~= '' and registration_token ~= ARGV[9] then
    return {'', '', '', '', 1, {}, {}}
end
local worker_created_text = redis.call('HGET', KEYS[3], 'created_time')
local worker_concurrency = tonumber(worker_concurrency_text)
local worker_limit = tonumber(worker_limit_text)
local worker_created = tonumber(worker_created_text)
if not worker_host or worker_host == ''
    or not worker_version or worker_version == ''
    or not worker_modes or worker_modes == '' or worker_modes ~= ARGV[4]
    or not worker_concurrency or worker_concurrency <= 0
    or not worker_limit or worker_limit <= 0
    or not registration_token or registration_token == ''
    or not worker_created or worker_created <= 0 or worker_created > now then
    return redis.error_reply('CORRUPT_WORKER_METADATA')
end

local worker_last_heartbeat_text = redis.call('HGET', KEYS[3], 'last_heartbeat')
local worker_heartbeat_timeout_text = redis.call('HGET', KEYS[3], 'heartbeat_timeout')
local worker_offline_time = redis.call('HGET', KEYS[3], 'offline_time')
local worker_last_heartbeat = tonumber(worker_last_heartbeat_text)
local worker_heartbeat_timeout = tonumber(worker_heartbeat_timeout_text)
if not worker_last_heartbeat_text
    or not worker_heartbeat_timeout_text
    or not worker_last_heartbeat
    or not worker_heartbeat_timeout
    or worker_last_heartbeat < 0
    or worker_heartbeat_timeout <= 0
    or worker_last_heartbeat > now then
    return redis.error_reply('CORRUPT_WORKER_HEARTBEAT')
end
if worker_offline_time == false then
    return redis.error_reply('CORRUPT_WORKER_OFFLINE_TIME')
end
if worker_offline_time ~= '' then
    local offline_time = tonumber(worker_offline_time)
    if not offline_time or offline_time <= 0 or offline_time > now then
        return redis.error_reply('CORRUPT_WORKER_OFFLINE_TIME')
    end
    return {'', '', '', '', 1, {}, {}}
end
if now - worker_last_heartbeat >= worker_heartbeat_timeout then
    return {'', '', '', '', 1, {}, {}}
end

local function accepts_type(key, expected)
    local actual = storage_type(key)
    return actual == 'none' or actual == expected
end

local function indexes_are_valid()
    if not accepts_type(KEYS[1], 'hash')
        or not accepts_type(KEYS[2], 'hash') then
        return false
    end
    for _, mode in ipairs({'http', 'browser'}) do
        if not accepts_type(prefix .. 'queue:' .. mode .. ':ready', 'zset')
            or not accepts_type(prefix .. 'queue:' .. mode .. ':delayed', 'zset')
            or not accepts_type(prefix .. 'processing:' .. mode, 'zset')
            or not accepts_type(prefix .. 'pending_exclusions:' .. mode, 'zset')
            or not accepts_type(prefix .. 'ready_events:' .. mode, 'zset') then
            return false
        end
    end
    return true
end

if not indexes_are_valid() then return redis.error_reply('CORRUPT_INDEX_TYPE') end

local function pad(value, width)
    value = tostring(value)
    return string.rep('0', width - string.len(value)) .. value
end

local function request_key(segment)
    return prefix .. 'request:' .. segment
end

local function exclusion_key(mode)
    return prefix .. 'pending_exclusions:' .. mode
end

local function ready_events_key(mode)
    return prefix .. 'ready_events:' .. mode
end

local function add_ready_event(mode, event)
    redis.call('ZADD', ready_events_key(mode), 0, event)
end

local function ready_parts(member)
    if type(member) ~= 'string' then return nil end
    local queue_revision, event_revision, segment =
        string.match(member, '^(%d+)|(%d+)|([^|]+)$')
    if queue_revision and #queue_revision == 32
        and event_revision and #event_revision == 32 then
        return queue_revision, event_revision, segment
    end
    return nil
end

local function event_parts(event)
    if type(event) ~= 'string' then return nil end
    local event_revision, member = string.match(event, '^(%d+)|(.+)$')
    if not event_revision or #event_revision ~= 32 then return nil end
    local _, member_revision, segment = ready_parts(member)
    if member_revision ~= event_revision or not segment then return nil end
    return member, segment
end

local function remove_ready_event(key, segment, mode, member)
    local _, event_revision, member_segment = ready_parts(member)
    if member_segment == segment then
        redis.call('ZREM', ready_events_key(mode), event_revision .. '|' .. member)
    end

    if storage_type(key) ~= 'hash' then return end
    local stored = redis.call('HGET', key, 'ready_event')
    local referenced, referenced_segment = event_parts(stored)
    if referenced_segment ~= segment then return end

    local active = false
    for _, candidate_mode in ipairs({'http', 'browser'}) do
        if redis.call('ZSCORE', prefix .. 'queue:' .. candidate_mode .. ':ready',
            referenced) ~= false then
            active = true
        end
    end
    if referenced == member or not active then
        redis.call('ZREM', ready_events_key('http'), stored)
        redis.call('ZREM', ready_events_key('browser'), stored)
        redis.call('HSET', key, 'ready_event', '')
    end
end

local function discard_ready_event(mode, event, member)
    redis.call('ZREM', ready_events_key(mode), event)
    local referenced, segment = event_parts(event)
    if referenced ~= member then segment = nil end
    local key = segment and request_key(segment) or ''
    if segment and storage_type(key) == 'hash'
        and redis.call('HGET', key, 'ready_event') == event then
        redis.call('HSET', key, 'ready_event', '')
    end
end

local function worker_segment(worker)
    local encoded = {}
    for index = 1, string.len(worker) do
        encoded[index] = string.format('%02x', string.byte(worker, index))
    end
    return table.concat(encoded)
end

local function exclusion_member(worker, segment)
    return worker_segment(worker) .. '|' .. segment
end

local function add_pending_exclusions(mode, segment)
    local failed_workers = request_key(segment) .. ':failed_workers'
    if storage_type(failed_workers) ~= 'list' then return end
    for _, worker in ipairs(redis.call('LRANGE', failed_workers, 0, MAX_REQUEUES - 1)) do
        redis.call('ZADD', exclusion_key(mode), 0, exclusion_member(worker, segment))
    end
end

local function remove_pending_exclusions(mode, segment)
    local failed_workers = request_key(segment) .. ':failed_workers'
    if storage_type(failed_workers) ~= 'list' then return end
    for _, worker in ipairs(redis.call('LRANGE', failed_workers, 0, MAX_REQUEUES - 1)) do
        redis.call('ZREM', exclusion_key(mode), exclusion_member(worker, segment))
    end
end

local function segment_from_member(member)
    if type(member) ~= 'string' then return nil end
    return string.match(member, '([^|]+)$')
end

local function member_segment(kind, member)
    if type(member) ~= 'string' then return nil end
    if kind == 'ready' then
        local _, _, segment = ready_parts(member)
        return segment
    elseif kind == 'delayed' then
        local due_time, sequence, segment = string.match(member, '^(%d+)|(%d+)|([^|]+)$')
        if due_time and #due_time == 19 and sequence and #sequence == 32 then
            return segment
        end
    end
    return nil
end

local function increment_decimal(value, max, width)
    if type(value) ~= 'string' or not string.match(value, '^%d+$') then return nil end
    value = string.gsub(value, '^0+', '')
    if value == '' then value = '0' end
    if string.len(value) > width or (string.len(value) == width and value >= max) then
        return nil
    end

    local digits = {string.byte(value, 1, -1)}
    local index = #digits
    while index > 0 and digits[index] == 57 do
        digits[index] = 48
        index = index - 1
    end
    if index == 0 then
        table.insert(digits, 1, 49)
    else
        digits[index] = digits[index] + 1
    end
    return string.char(unpack(digits))
end

local function plan_sequences(count)
    local current = redis.call('HGET', KEYS[1], 'enqueue_sequence') or '0'
    local sequences = {}
    for _ = 1, count do
        current = increment_decimal(current, MAX_SEQUENCE, 32)
        if not current then return nil end
        table.insert(sequences, string.rep('0', 32 - string.len(current)) .. current)
    end
    return sequences, current
end

local function next_version(value)
    return increment_decimal(value, MAX_I64, 19)
end

local function parse_mode(value)
    if value == 'http' or value == 'browser' then return value end
    return nil
end

local function parse_priority(value)
    if type(value) ~= 'string' or not string.match(value, '^%-?%d+$') then return nil end
    local parsed = tonumber(value)
    if not parsed or parsed < -2147483648 or parsed > 2147483647 then return nil end
    return parsed
end

local function parse_requeues(value)
    if type(value) ~= 'string' or not string.match(value, '^%d+$') then return nil end
    local parsed = tonumber(value)
    if not parsed or parsed > 2147483647 then return nil end
    return parsed
end

local function remove_active(segment, mode)
    if parse_mode(mode) then
        redis.call('ZREM', prefix .. 'processing:' .. mode, segment)
        local other = mode == 'http' and 'browser' or 'http'
        redis.call('ZREM', prefix .. 'processing:' .. other, segment)
    else
        redis.call('ZREM', prefix .. 'processing:http', segment)
        redis.call('ZREM', prefix .. 'processing:browser', segment)
    end
end

local function remove_stored_queue(key, segment)
    local mode = parse_mode(redis.call('HGET', key, 'mode'))
    local queue_kind = redis.call('HGET', key, 'queue_kind')
    local member = redis.call('HGET', key, 'queue_member')
    local stored_segment = member_segment(queue_kind, member) or segment_from_member(member)
    if (queue_kind == 'ready' or queue_kind == 'delayed')
        and member and member ~= '' and stored_segment == segment then
        if mode then
            if queue_kind == 'ready' then remove_ready_event(key, segment, mode, member) end
            redis.call('ZREM', prefix .. 'queue:' .. mode .. ':' .. queue_kind, member)
        else
            redis.call('ZREM', prefix .. 'queue:http:' .. queue_kind, member)
            redis.call('ZREM', prefix .. 'queue:browser:' .. queue_kind, member)
        end
    end
end

local function write_completion(key, segment, version, worker, message)
    local completion = request_key(segment) .. ':completion:' .. version
    local kind = storage_type(completion)
    if kind ~= 'none' and kind ~= 'hash' then redis.call('DEL', completion) end
    redis.call('HSET', completion,
        'task_id', redis.call('HGET', key, 'task_id') or '',
        'trace_id', redis.call('HGET', key, 'trace_id') or '',
        'node', redis.call('HGET', key, 'node') or '',
        'worker_id', worker or '',
        'state', '3',
        'error', message)
end

local function quarantine(key, segment, message)
    if storage_type(key) ~= 'hash' then
        remove_active(segment, nil)
        return
    end

    local version = redis.call('HGET', key, 'version')
    if type(version) ~= 'string' or not string.match(version, '^%d+$') then version = '0' end
    local worker = redis.call('HGET', key, 'leased_by') or ''
    local mode = redis.call('HGET', key, 'mode')
    if redis.call('HGET', key, 'state') == '0' and parse_mode(mode) then
        remove_pending_exclusions(mode, segment)
    end
    remove_active(segment, mode)
    remove_stored_queue(key, segment)
    write_completion(key, segment, version, worker, message)
    redis.call('HSET', key,
        'state', '3', 'leased_by', '', 'lease_time', '0', 'ack_version', '',
        'queue_kind', '', 'queue_member', '', 'ready_event', '', 'updated_time', now_text)
end

-- A queue can contain an orphaned member after its Request moved elsewhere.
-- Preserve a known active or terminal Request, and preserve a pending Request
-- that still has another valid membership. Other recoverable records are
-- quarantined so malformed state cannot remain pending without an index.
local function discard_queue_member(mode, kind, member, message)
    local segment = segment_from_member(member)
    local key = segment and request_key(segment) or ''
    if kind == 'ready' then remove_ready_event(key, segment or '', mode, member) end
    redis.call('ZREM', prefix .. 'queue:' .. mode .. ':' .. kind, member)
    if not segment then return end

    if storage_type(key) ~= 'hash' then
        remove_pending_exclusions(mode, segment)
        remove_active(segment, nil)
        return
    end

    local state = redis.call('HGET', key, 'state')
    if state == '1' or state == '2' or state == '3' then
        remove_pending_exclusions(mode, segment)
        return
    end

    -- A Request can have a legitimate membership elsewhere when this member is
    -- a duplicate dangling index. Preserve that Request and only discard this
    -- member. Any other pending mismatch is not recoverable from queue state.
    local stored_mode = parse_mode(redis.call('HGET', key, 'mode'))
    local stored_kind = redis.call('HGET', key, 'queue_kind')
    local stored_member = redis.call('HGET', key, 'queue_member')
    if state == '0'
        and stored_mode and (stored_kind == 'ready' or stored_kind == 'delayed')
        and stored_member and stored_member ~= ''
        and member_segment(stored_kind, stored_member) == segment
        and redis.call('ZSCORE', prefix .. 'queue:' .. stored_mode .. ':' .. stored_kind,
            stored_member) ~= false then
        return
    end

    quarantine(key, segment, message)
end

local sequences = {}
local sequence_index = 1
local function enqueue(key, mode, priority, next_time, segment)
    local sequence = sequences[sequence_index]
    sequence_index = sequence_index + 1
    if pad(next_time, 19) <= pad(now_text, 19) then
        local member = sequence .. '|' .. sequence .. '|' .. segment
        local event = sequence .. '|' .. member
        redis.call('ZADD', prefix .. 'queue:' .. mode .. ':ready', -priority, member)
        add_ready_event(mode, event)
        redis.call('HSET', key,
            'queue_kind', 'ready', 'queue_member', member, 'ready_event', event)
    else
        local member = pad(next_time, 19) .. '|' .. sequence .. '|' .. segment
        redis.call('ZADD', prefix .. 'queue:' .. mode .. ':delayed', 0, member)
        redis.call('HSET', key,
            'queue_kind', 'delayed', 'queue_member', member, 'ready_event', '')
    end
end

local function lease_millis(value)
    if type(value) ~= 'string' or not string.match(value, '^%d+$') then return nil end
    value = string.gsub(value, '^0+', '')
    if value == '' then value = '0' end
    if string.len(value) > 16 or (string.len(value) == 16 and value > '9007199254740991') then
        return nil
    end
    return tonumber(value)
end

-- Delayed promotion reuses the Request's original queue sequence to preserve FIFO. Each promoted
-- member still receives a distinct event revision so cursor pagination cannot skip siblings.
local due_by_mode = {}
local promotions = 0
for _, mode in ipairs(modes) do
    local delayed = prefix .. 'queue:' .. mode .. ':delayed'
    local due = redis.call('ZRANGEBYLEX', delayed, '-',
        '[' .. pad(now_text, 19) .. '|' .. string.char(255), 'LIMIT', 0, MAX_PROMOTION)
    due_by_mode[mode] = due
    promotions = promotions + #due
end

local planned, final_sequence = plan_sequences(promotions)
if not planned then return redis.error_reply('SEQUENCE_OVERFLOW') end
sequences = planned
if promotions > 0 then
    redis.call('HSET', KEYS[1], 'enqueue_sequence', final_sequence)
end

local function inspection_start(key, field)
    local total = redis.call('ZCARD', key)
    if total == 0 then
        redis.call('HDEL', KEYS[1], field)
        return nil
    end

    local stored = redis.call('HGET', KEYS[1], field)
    local offset = 0
    if type(stored) == 'string' and string.match(stored, '^%d+$') and #stored <= 10 then
        offset = tonumber(stored) or 0
    end
    if offset >= total then offset = 0 end
    return offset
end

local function inspection_end(key, field, offset, count)
    local total = redis.call('ZCARD', key)
    if total == 0 then
        redis.call('HDEL', KEYS[1], field)
    else
        redis.call('HSET', KEYS[1], field, (offset + count) % total)
    end
end

local function inspect_processing(index_mode, segment, score)
    local key = request_key(segment)
    if storage_type(key) ~= 'hash' then
        redis.call('ZREM', prefix .. 'processing:' .. index_mode, segment)
        return
    end

    local state = redis.call('HGET', key, 'state')
    if state == '0' or state == '2' or state == '3' then
        remove_active(segment, redis.call('HGET', key, 'mode'))
        return
    end
    if state ~= '1' then
        quarantine(key, segment, 'stored Request lease has an invalid state')
        return
    end

    local mode = parse_mode(redis.call('HGET', key, 'mode'))
    local worker = redis.call('HGET', key, 'leased_by')
    local version = redis.call('HGET', key, 'version')
    local lease_time = lease_millis(redis.call('HGET', key, 'lease_time'))
    local lease_score = tonumber(score)
    local version_valid = next_version(version) ~= nil or version == MAX_I64
    if not mode
        or type(worker) ~= 'string' or worker == ''
        or not version_valid
        or not lease_time
        or not lease_score
    then
        quarantine(key, segment, 'stored Request lease does not match its fields')
    elseif mode ~= index_mode or lease_score ~= lease_time then
        -- The Request Hash is authoritative. Repair a stale or misplaced
        -- processing index without changing requeue state.
        remove_active(segment, nil)
        redis.call('ZADD', prefix .. 'processing:' .. mode, lease_time, segment)
    end
end

local function inspect_processing_index(mode)
    local processing = prefix .. 'processing:' .. mode
    local field = 'processing_scan:' .. mode
    local offset = inspection_start(processing, field)
    if not offset then return end

    local values = redis.call('ZRANGE', processing,
        offset, offset + MAX_PROCESSING_INSPECTION - 1,
        'WITHSCORES')
    local count = #values / 2
    for index = 1, #values, 2 do
        inspect_processing(mode, values[index], values[index + 1])
    end
    inspection_end(processing, field, offset, count)
end

for _, mode in ipairs({'http', 'browser'}) do
    inspect_processing_index(mode)
end

local function delayed_request(mode, member)
    local due_time, sequence, segment = string.match(member, '^(%d+)|(%d+)|([^|]+)$')
    if not due_time or #due_time ~= 19 or not sequence or #sequence ~= 32 then
        discard_queue_member(mode, 'delayed', member,
            'stored Request delayed queue has an invalid member')
        return nil
    end

    local key = request_key(segment)
    if storage_type(key) ~= 'hash' then
        discard_queue_member(mode, 'delayed', member,
            'stored Request delayed queue has no Request record')
        return nil
    end

    if redis.call('HGET', key, 'state') ~= '0' then
        discard_queue_member(mode, 'delayed', member,
            'stored Request delayed queue has an invalid state')
        return nil
    end

    local stored_mode = parse_mode(redis.call('HGET', key, 'mode'))
    local priority = parse_priority(redis.call('HGET', key, 'priority'))
    local next_time = redis.call('HGET', key, 'next_time')
    local queue_matches = redis.call('HGET', key, 'queue_kind') == 'delayed'
        and redis.call('HGET', key, 'queue_member') == member
    if stored_mode ~= mode
        or not priority
        or not next_time
        or not string.match(next_time, '^%d+$')
        or #next_time > 19
        or pad(next_time, 19) ~= due_time
        or not queue_matches then
        discard_queue_member(mode, 'delayed', member,
            'stored Request delayed queue does not match its fields')
        return nil
    end

    return key, sequence, segment, priority
end

local function inspect_delayed(mode)
    local delayed = prefix .. 'queue:' .. mode .. ':delayed'
    local field = 'delayed_scan:' .. mode
    local offset = inspection_start(delayed, field)
    if not offset then return end

    local values = redis.call('ZRANGE', delayed, offset, offset + MAX_INSPECTION - 1,
        'WITHSCORES')
    local count = #values / 2
    for index = 1, #values, 2 do
        if tonumber(values[index + 1]) ~= 0 then
            discard_queue_member(mode, 'delayed', values[index],
                'stored Request delayed queue has an invalid score')
        else
            delayed_request(mode, values[index])
        end
    end
    inspection_end(delayed, field, offset, count)
end

for _, mode in ipairs(modes) do
    inspect_delayed(mode)
end

for _, mode in ipairs(modes) do
    local delayed = prefix .. 'queue:' .. mode .. ':delayed'
    for _, member in ipairs(due_by_mode[mode]) do
        local event_revision = sequences[sequence_index]
        sequence_index = sequence_index + 1
        local key, sequence, segment, priority = delayed_request(mode, member)
        if key then
            local ready_member = sequence .. '|' .. event_revision .. '|' .. segment
            local event = event_revision .. '|' .. ready_member
            redis.call('ZADD', prefix .. 'queue:' .. mode .. ':ready', -priority, ready_member)
            add_ready_event(mode, event)
            redis.call('ZREM', delayed, member)
            redis.call('HSET', key,
                'queue_kind', 'ready', 'queue_member', ready_member, 'ready_event', event)
        end
    end
end

local claimed = {}
local seen_traces = {}
local traces = {}
local discarded = 0
local inspected = {}
local selection_limit = math.max(1, math.floor(MAX_SELECTION / #modes))
local revision = redis.call('HGET', KEYS[1], 'enqueue_sequence') or '0'
if type(revision) ~= 'string' or not string.match(revision, '^%d+$')
    or #revision > 32 then
    return redis.error_reply('CORRUPT_SEQUENCE')
end
revision = pad(revision, 32)

local function refresh_cursor(mode)
    local position = cursors[mode]
    if position.member == '' then
        position.revision = revision
        return true
    end

    local ready = prefix .. 'queue:' .. mode .. ':ready'
    local cursor_score = tonumber(redis.call('ZSCORE', ready, position.member))
    if not cursor_score then
        position.member = ''
        position.revision = revision
        return true
    end

    local minimum = '-'
    if position.revision ~= '' then
        minimum = '(' .. position.revision .. '|' .. string.char(255)
    end
    local events = redis.call('ZRANGEBYLEX', ready_events_key(mode), minimum, '+',
        'LIMIT', 0, MAX_CURSOR_INSPECTION + 1)
    local count = math.min(#events, MAX_CURSOR_INSPECTION)
    for index = 1, count do
        local event = events[index]
        local event_revision, member = string.match(event, '^(%d+)|(.+)$')
        local _, member_revision, segment = ready_parts(member)
        if not event_revision or #event_revision ~= 32
            or member_revision ~= event_revision or not segment then
            discard_ready_event(mode, event, member)
            position.member = ''
            position.revision = revision
            return true
        else
            local score = tonumber(redis.call('ZSCORE', ready, member))
            if not score then
                discard_ready_event(mode, event, member)
            elseif position.member ~= ''
                and (score < cursor_score
                    or (score == cursor_score and member < position.member)) then
                local segment = member_segment('ready', member)
                local failed_workers = segment and request_key(segment) .. ':failed_workers' or ''
                if not segment or storage_type(failed_workers) ~= 'list'
                    or redis.call('ZSCORE', exclusion_key(mode),
                        exclusion_member(worker_id, segment)) == false then
                    position.member = ''
                end
            end
            position.revision = event_revision
        end
    end
    if #events <= MAX_CURSOR_INSPECTION then
        position.revision = revision
        return true
    end
    return false
end

local scan_complete = true
for _, mode in ipairs(modes) do
    if not refresh_cursor(mode) then scan_complete = false end
end

local function next_candidate(mode)
    local ready = prefix .. 'queue:' .. mode .. ':ready'
    local total = redis.call('ZCARD', ready)
    if total == 0 then
        cursors[mode].member = ''
        cursors[mode].revision = revision
        return nil, nil, true
    end

    local offset = 0
    local cursor = cursors[mode].member
    if cursor ~= '' then
        local rank = redis.call('ZRANK', ready, cursor)
        if rank then
            offset = rank + 1
        else
            cursors[mode].member = ''
        end
    end
    local count = inspected[mode] or 0
    local remaining = selection_limit - count
    if remaining <= 0 then return nil, nil, false end

    local values = redis.call('ZRANGE', ready, offset, offset + remaining - 1, 'WITHSCORES')
    for index = 1, #values, 2 do
        local member = values[index]
        local _, _, segment = ready_parts(member)
        if not segment then
            return member, tonumber(values[index + 1]), true
        end

        local failed_workers = request_key(segment) .. ':failed_workers'
        if storage_type(failed_workers) ~= 'list'
            or redis.call('ZSCORE', exclusion_key(mode),
                exclusion_member(worker_id, segment)) == false then
            return member, tonumber(values[index + 1]), true
        end
        inspected[mode] = (inspected[mode] or 0) + 1
        cursors[mode].member = member
        offset = offset + 1
    end
    if offset >= total then
        cursors[mode].member = ''
        return nil, nil, true
    end
    return nil, nil, false
end

while scan_complete and #claimed < limit do
    local selected_mode = nil
    local selected_member = nil
    local selected_score = nil
    local unresolved = false
    for _, mode in ipairs(modes) do
        local member, score, resolved = next_candidate(mode)
        if not resolved then unresolved = true end
        if member then
            if not selected_member or score < selected_score
                or (score == selected_score and member < selected_member) then
                selected_mode = mode
                selected_member = member
                selected_score = score
            end
        end
    end
    if unresolved then break end
    if not selected_member then break end
    local claimed_before = #claimed

    local _, _, segment = ready_parts(selected_member)
    if not segment then
        discard_queue_member(selected_mode, 'ready', selected_member,
            'stored Request ready queue has an invalid member')
    else
        local key = request_key(segment)
        if storage_type(key) ~= 'hash' then
            remove_pending_exclusions(selected_mode, segment)
            remove_ready_event(key, segment, selected_mode, selected_member)
            redis.call('ZREM', prefix .. 'queue:' .. selected_mode .. ':ready', selected_member)
            remove_active(segment, nil)
        else
            local state = redis.call('HGET', key, 'state')
            if state ~= '0' then
                discard_queue_member(selected_mode, 'ready', selected_member,
                    'stored Request ready queue has an invalid state')
            else
                local stored_mode = parse_mode(redis.call('HGET', key, 'mode'))
                local priority = parse_priority(redis.call('HGET', key, 'priority'))
                local version = redis.call('HGET', key, 'version')
                local requeue_count = parse_requeues(redis.call('HGET', key, 'requeue_count'))
                local requeue_limit = parse_requeues(redis.call('HGET', key, 'requeue_limit'))
                local failed_workers_key = request_key(segment) .. ':failed_workers'
                local failed_workers_type = storage_type(failed_workers_key)
                local next_time = redis.call('HGET', key, 'next_time')
                local queue_matches = redis.call('HGET', key, 'queue_kind') == 'ready'
                    and redis.call('HGET', key, 'queue_member') == selected_member
                local next = next_version(version)
                if stored_mode ~= selected_mode
                    or not priority
                    or not requeue_count
                    or not requeue_limit
                    or requeue_limit < 0
                    or requeue_limit > MAX_REQUEUES
                    or requeue_count > requeue_limit
                    or (failed_workers_type ~= 'none' and failed_workers_type ~= 'list')
                    or not next_time
                    or not string.match(next_time, '^%d+$')
                    or #next_time > 19
                    or pad(next_time, 19) > pad(now_text, 19)
                    or not queue_matches then
                    discard_queue_member(selected_mode, 'ready', selected_member,
                        'stored Request ready queue does not match its fields')
                elseif version == MAX_I64 then
                    discard_queue_member(selected_mode, 'ready', selected_member,
                        'request version overflow while claiming')
                elseif not next then
                    discard_queue_member(selected_mode, 'ready', selected_member,
                        'stored Request has invalid version')
                else
                    remove_pending_exclusions(selected_mode, segment)
                    remove_ready_event(key, segment, selected_mode, selected_member)
                    redis.call('ZREM', prefix .. 'queue:' .. selected_mode .. ':ready',
                        selected_member)
                    redis.call('HSET', key,
                        'state', '1', 'version', next, 'leased_by', worker_id,
                        'lease_time', now_text, 'ack_version', '', 'queue_kind', '',
                        'queue_member', '', 'ready_event', '',
                        'updated_time', now_text)
                    -- A Request must have one active mode projection even if an
                    -- earlier damaged index placed the segment in the other mode.
                    remove_active(segment, nil)
                    redis.call('ZADD', prefix .. 'processing:' .. stored_mode, now, segment)

                    local failed_workers = redis.call(
                        'LRANGE', failed_workers_key, 0, MAX_REQUEUES - 1)
                    if #failed_workers == 0 then failed_workers = cjson.empty_array end

                    local trace_id = redis.call('HGET', key, 'trace_id') or ''
                    -- Keep snapshot bytes out of each Request's JSON and return flat ID/value pairs.
                    if trace_id ~= '' and not seen_traces[trace_id] then
                        seen_traces[trace_id] = true
                        local stored = redis.call('HGET', KEYS[2], trace_id)
                        if stored then
                            table.insert(traces, trace_id)
                            table.insert(traces, stored)
                        end
                    end
                    table.insert(claimed, cjson.encode({
                        segment = segment,
                        id = redis.call('HGET', key, 'id') or '',
                        task_id = redis.call('HGET', key, 'task_id') or '',
                        trace_id = trace_id,
                        node = redis.call('HGET', key, 'node') or '',
                        mode = stored_mode,
                        priority = priority,
                        next_time = redis.call('HGET', key, 'next_time') or '0',
                        version = next,
                        requeue_count = requeue_count,
                        requeue_limit = requeue_limit,
                        leased_by = worker_id,
                        lease_time = now_text,
                        snapshot = redis.call('HGET', key, 'snapshot') or '',
                        snapshot_hash = redis.call('HGET', key, 'snapshot_hash') or '',
                        failed_workers = failed_workers
                    }))
                end
            end
        end
    end

    if #claimed == claimed_before then
        discarded = discarded + 1
        if discarded >= MAX_SELECTION then break end
    end
end

return {
    cursors.http.revision,
    cursors.http.member,
    cursors.browser.revision,
    cursors.browser.member,
    scan_complete and 1 or 0,
    claimed,
    traces
}
