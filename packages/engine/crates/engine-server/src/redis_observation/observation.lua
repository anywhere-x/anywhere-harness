-- MB-08 / SV-03. One hash slot per deployment/session/agent. Observation
-- transport follows the current leases; the volatile document has its own lifecycle.
local leases, stream, versions, progress, directory = unpack(KEYS)
local op = ARGV[1]
-- Progress reads do not touch subscription leases, streams or the directory.
if op == 'live_load' or op == 'live_load_items' or op == 'live_binding' or op == 'live_prepare' then
    versions, progress = unpack(KEYS)
elseif op == 'live_retire_empty' then
    versions, progress, directory = unpack(KEYS)
elseif op == 'live_remove_unwatched' then
    leases, progress, directory = unpack(KEYS)
elseif op == 'live_step' then
    leases, versions, progress = unpack(KEYS)
elseif op == 'live_fence' then
    progress = KEYS[1]
end

local lease_key
if op == 'subscribe' or op == 'reanchor' or op == 'read' or op == 'renew' or op == 'release' then
    lease_key = KEYS[#KEYS]
end

-- Scope is already in the stream hash tag. Use ordinary Pub/Sub to share
-- notifications across all 64 buckets without another command connection.
local function notify()
    local scope = string.match(stream, '{([0-9a-f]+)%.[0-9a-f]+}')
    if scope then redis.pcall('PUBLISH', 'ao:v1:{' .. scope .. '}:observation', stream) end
end

local function now_ms()
    local time = redis.call('TIME')
    return time[1] * 1000 + math.floor(time[2] / 1000)
end

-- The last expiry is enough for a publication. Empty scopes need no
-- clock read; only lease changes need a sweep and an exact cardinality.
local function watch_deadline()
    local deadline = redis.call('ZREVRANGE', leases, 0, 0, 'WITHSCORES')[2]
    if deadline and tonumber(deadline) > now_ms() then return deadline end
end

if op == 'has_watch' then
    return {watch_deadline() and 'watched' or 'unwatched'}
end

local function last_live_revision()
    return redis.call('HGET', versions, 'live') or '0'
end

-- Fetch the fields required by this mutation alongside the fixed seven
-- metadata fields. Redis returns false for each absent hash field.
local function live_metadata(...)
    local state = redis.call('HMGET', progress, 'etag', 'incarnation', 'version', 'owner', 'rev', 'count', 'bytes', ...)
    if not state[1] and op == 'live_remove_unwatched' then return {} end
    if not state[1] then return {'', '', '', '', last_live_revision(), '0', '0'} end
    return state
end

local function with_live_items(state)
    if state[1] ~= '' then
        local fields = redis.call('HGETALL', progress)
        for i = 1, #fields, 2 do
            if string.sub(fields[i], 1, 2) == 'i:' then state[#state + 1] = fields[i + 1] end
        end
    end
    return state
end

if op == 'live_step' then
    local state = with_live_items(live_metadata())
    table.insert(state, 1, watch_deadline() and 'watched' or 'unwatched')
    return state
end

if op == 'live_load' then
    return with_live_items(live_metadata())
end

if op == 'live_binding' then return live_metadata() end

if op == 'live_load_items' then
    local lookup = {}
    for i = 2, #ARGV do lookup[#lookup + 1] = 'i:' .. ARGV[i] end
    local fields = live_metadata(unpack(lookup))
    local state = {unpack(fields, 1, 7)}
    for i = 8, #fields do
        if fields[i] then state[#state + 1] = fields[i] end
    end
    return state
end

if op == 'live_fence' then
    local state = redis.call('HMGET', progress, 'etag', 'incarnation', 'version', 'owner', 'r:' .. ARGV[2])
    if not state[1] or state[4] == '' or not state[5] then return {} end
    state[5] = nil
    return state
end

if op == 'live_prepare' then
    local current = redis.call('HMGET', progress, 'incarnation', 'version')
    if current[1] then return {current[1], current[2], 'existing'} end
    local incarnation, version, etag, ttl = unpack(ARGV, 2)
    local rev = last_live_revision()
    redis.call('HSET', progress, 'etag', etag, 'incarnation', incarnation,
        'version', version, 'owner', '', 'rev', rev, 'count', '0', 'bytes', '0')
    redis.call('PEXPIRE', progress, ttl)
    return {incarnation, version, 'created'}
end

local function update_expiry()
    local deadline = redis.call('ZREVRANGE', leases, 0, 0, 'WITHSCORES')[2]
    redis.call('PEXPIREAT', leases, deadline)
    redis.call('PEXPIREAT', stream, deadline)
    redis.call('PEXPIREAT', versions, deadline)
end

local now, deadline
local active = 0
if op == 'subscribe' or op == 'reanchor' or op == 'release' or op == 'renew' then
    now = now_ms()
    redis.call('ZREMRANGEBYSCORE', leases, '-inf', now)
    active = redis.call('ZCARD', leases)
    if active == 0 then redis.call('DEL', stream, versions) end
elseif op == 'read' then
    -- The per-reader key expires at the same deadline as the sorted-set score.
    -- This avoids a sorted-set lookup plus a Redis clock read for every poll.
    if redis.call('EXISTS', lease_key) == 0 then return {'expired'} end
    -- When the caller is already due for renewal, fold the lease heartbeat into
    -- this read. Quiet readers still use the standalone renew action.
    local renew_ttl = ARGV[8]
    if renew_ttl ~= '' then
        now = now_ms()
        redis.call('ZREMRANGEBYSCORE', leases, '-inf', now)
        active = redis.call('ZCARD', leases)
        if active == 0 then
            redis.call('DEL', stream, versions)
            return {'expired'}
        end
        if not redis.call('ZSCORE', leases, ARGV[2]) then return {'expired'} end
        if redis.call('EXISTS', stream) == 0 then return {'unavailable'} end
        local lease_deadline = now + tonumber(renew_ttl)
        redis.call('ZADD', leases, lease_deadline, ARGV[2])
        redis.call('SET', lease_key, '1')
        redis.call('PEXPIREAT', lease_key, lease_deadline)
        update_expiry()
    end
elseif op ~= 'live_activate' and op ~= 'live_retire_empty' then
    -- All transport keys already expire with the last lease. First subscribe
    -- clears orphaned history before it creates a new stream anchor.
    deadline = watch_deadline()
    if deadline then active = 1 end
end

local function expire_versions()
    redis.call('PEXPIREAT', versions, deadline)
end

local function tail()
    local row = redis.call('XREVRANGE', stream, '+', '-', 'COUNT', 1)[1]
    if row then return row[1], row[2][2] end
end

local function record_bytes(fields)
    if #fields == 2 then return 0 end -- Invisible anchor.
    local bytes = 0
    for _, value in ipairs(fields) do bytes = bytes + #value end
    return bytes
end

local function stream_usage(retained)
    local count = redis.call('XLEN', stream)
    local total = tonumber(redis.call('HGET', versions, 'stream_bytes'))
    if not total then
        total = 0
        for _, row in ipairs(redis.call('XRANGE', stream, '-', '+', 'COUNT', retained)) do
            total = total + record_bytes(row[2])
        end
    end
    return count, total
end

local function append_record(kind, version, nonce, retained, max_bytes, payload, count, total, trimmed)
    local fields = {'nonce', nonce, 'kind', kind, 'rev', version}
    if payload then
        fields[#fields + 1] = 'payload'
        fields[#fields + 1] = payload
    end
    local bytes = record_bytes(fields)
    while count > 0 and (count >= tonumber(retained) or total + bytes > tonumber(max_bytes)) do
        local oldest = redis.call('XRANGE', stream, '-', '+', 'COUNT', 1)[1]
        total = total - record_bytes(oldest[2])
        redis.call('XDEL', stream, oldest[1])
        count = count - 1
        if trimmed then trimmed.bytes = total end
    end
    redis.call('XADD', stream, '*', unpack(fields))
    return tostring(bytes), count + 1, (count == 0 and 0 or total) + bytes
end

local function append(kind, version, nonce, retained, max_bytes, payload, trimmed)
    local count, total = stream_usage(retained)
    local bytes, _, size = append_record(kind, version, nonce, retained, max_bytes, payload, count, total, trimmed)
    if kind == 'live' or kind == 'docs' then
        redis.call('HSET', versions, 'stream_bytes', size, kind, version)
    else
        redis.call('HSET', versions, 'stream_bytes', size)
    end
    return {'published', bytes}
end

if op == 'subscribe' or op == 'reanchor' then
    local lease, ttl, cap, anchor = unpack(ARGV, 2)
    if op == 'reanchor' then
        -- An existing reader whose position was trimmed captures the current tail in place.
        -- It already holds a lease, so this never takes another capacity slot and never
        -- resurrects an expired reader; that reader must register a new lease instead.
        if not redis.call('ZSCORE', leases, lease) or redis.call('EXISTS', lease_key) == 0 then
            return {'expired'}
        end
    elseif active >= tonumber(cap) then
        return {'capacity'}
    end
    local tail_id, tail_nonce = tail()
    if not tail_id then
        -- Each stream has an invisible retained anchor while it is empty.
        redis.call('DEL', versions)
        local live_revision = redis.call('HGET', progress, 'rev')
        if live_revision then redis.call('HSET', versions, 'live', live_revision) end
        tail_id = redis.call('XADD', stream, '*', 'nonce', anchor)
        tail_nonce = anchor
    end
    local lease_deadline = now + tonumber(ttl)
    redis.call('ZADD', leases, lease_deadline, lease)
    redis.call('SET', lease_key, '1')
    redis.call('PEXPIREAT', lease_key, lease_deadline)
    update_expiry()
    return {'snapshot', tail_id, tail_nonce, redis.call('HGET', versions, 'refresh') or ''}
end

if op == 'docs' or op == 'docs_batch' or op == 'process_directory' or op == 'refresh' then
    if active == 0 then return {'skipped'} end
    if redis.call('TYPE', stream).ok ~= 'stream' then return {'unavailable'} end
    if op == 'refresh' then
        redis.call('HSET', versions, 'refresh', ARGV[2])
        expire_versions()
        notify()
        return {'refreshed'}
    end
    local version, nonce, retained, max_bytes, payload = unpack(ARGV, 2)
    if op == 'docs_batch' or op == 'process_directory' then
        -- A higher to_rev cannot supersede a batch with a different from_rev.
        local result = append(op, version, nonce, retained, max_bytes, payload)
        expire_versions()
        notify()
        return result
    end
    local previous = redis.call('HGET', versions, 'docs')
    if previous and tonumber(previous) >= tonumber(version) then return {'skipped'} end
    local result = append('docs', version, nonce, retained, max_bytes)
    expire_versions()
    notify()
    return result
end

local function can_publish_live(event)
    local directory_kind = redis.call('TYPE', directory).ok
    if directory_kind ~= 'none' and directory_kind ~= 'zset' then return false end
    return active == 0 or event == '' or redis.call('TYPE', stream).ok == 'stream'
end

local function publish_live(version, nonce, retained, max_bytes, event, trimmed)
    local result = append('live', version, nonce, retained, max_bytes, event, trimmed)
    -- Preserve the watermark while observers are alive, even after empty metadata expires.
    expire_versions()
    return result
end

local function publish_events(first_kind, first, second, retained, max_bytes, on_prefix)
    local docs = first_kind == 'docs_batch'
    local function failed_second(first_bytes, reason)
        if docs then
            -- The docs record is already in the ring. Keep the preview for
            -- repair and report exactly the prefix that subscribers can see.
            notify()
            return {'docs_only', first_bytes}
        end
        if on_prefix then on_prefix() end
        error(reason, 0)
    end

    if not second then
        return publish_live(first[1], first[2], retained, max_bytes, first[3])
    end
    -- Preserve command order if Redis cannot check access to the metadata
    -- writes that would otherwise be deferred past the second append.
    if not redis.acl_check_cmd
        or not redis.acl_check_cmd('HSET', versions, 'stream_bytes', 0, 'live', second[1])
        or not redis.acl_check_cmd('PEXPIREAT', versions, deadline) then
        local trimmed = {}
        local ok, prefix = pcall(append, first_kind, first[1], first[2], retained, max_bytes, first[3], trimmed)
        if not ok then
            if trimmed.bytes then redis.call('HSET', versions, 'stream_bytes', trimmed.bytes) end
            error(prefix, 0)
        end
        expire_versions()
        trimmed = {}
        local appended, live = pcall(publish_live, second[1], second[2], retained, max_bytes, second[3], trimmed)
        if not appended then
            if trimmed.bytes then redis.call('HSET', versions, 'stream_bytes', trimmed.bytes) end
            return failed_second(prefix[2], live)
        end
        return {docs and 'retired' or 'published', prefix[2], live[2]}
    end

    local count, total = stream_usage(retained)
    local trimmed = {}
    local written, first_bytes, next_count, next_total =
        pcall(append_record, first_kind, first[1], first[2], retained, max_bytes, first[3], count, total, trimmed)
    if not written then
        if trimmed.bytes then redis.call('HSET', versions, 'stream_bytes', trimmed.bytes) end
        error(first_bytes, 0)
    end
    trimmed.bytes = next_total
    local ok, second_bytes, _, final_total =
        pcall(append_record, 'live', second[1], second[2], retained, max_bytes, second[3], next_count, next_total, trimmed)
    -- Redis does not roll back a failed script. An accepted docs_batch does
    -- not advance the live watermark until the live removal also succeeds.
    if not ok and docs then
        redis.call('HSET', versions, 'stream_bytes', trimmed.bytes)
    else
        redis.call('HSET', versions, 'stream_bytes', ok and final_total or trimmed.bytes,
            'live', ok and second[1] or first[1])
    end
    expire_versions()
    if not ok then return failed_second(first_bytes, second_bytes) end
    return {docs and 'retired' or 'published', first_bytes, second_bytes}
end

local function unsigned(value)
    if type(value) == 'string' and string.match(value, '^%d+$') then return tonumber(value) end
end

-- An empty document has exactly the seven metadata fields. A populated
-- document needs the Rust transition and its document-wide compare-and-swap.
local function empty_live(state, max_revision)
    local revision = unsigned(state[5])
    return state[6] == '0' and state[7] == '0' and revision and revision <= tonumber(max_revision)
        and type(state[4]) == 'string' and redis.call('HLEN', progress) == 7
end

local function loaded_live(state)
    local snapshot = with_live_items(state)
    table.insert(snapshot, 1, 'loaded')
    return snapshot
end

if op == 'live_retire_empty' then
    local incarnation, version, owner, next_version, etag, max_revision, ttl = unpack(ARGV, 2)
    local state = live_metadata()
    if state[1] == '' or state[2] ~= incarnation or state[3] ~= version
        or owner == '' or state[4] ~= owner then
        return {'stale_binding'}
    end
    if not empty_live(state, max_revision) then return loaded_live(state) end
    -- There are no items or Run fields to remove, and no observer event.
    if not can_publish_live('') then return {'unavailable'} end
    redis.call('HSET', progress, 'etag', etag, 'version', next_version, 'owner', '')
    redis.call('PEXPIRE', progress, ttl)
    return {'skipped'}
end

if op == 'live_activate' then
    local incarnation, challenge, binding, etag, owner, max_revision = unpack(ARGV, 2)
    local state = live_metadata()
    if state[1] == '' or state[2] ~= incarnation or state[3] ~= challenge then
        return {'stale_binding'}
    end
    if ARGV[8] == 'created' and state[4] ~= '' then return {'stale_binding'} end
    if not empty_live(state, max_revision) then return loaded_live(state) end
    if not can_publish_live('') then return {'unavailable'} end
    redis.call('HSET', progress, 'etag', etag, 'version', binding, 'owner', owner)
    redis.call('PERSIST', progress)
    return {'activated'}
end

if op == 'live_model_transition' then
    local incarnation, binding, owner, etag, member, order, key, encoded, entry_bytes,
        max_rev, max_items, max_document, retained, max_bytes, put_nonce, remove_nonce = unpack(ARGV, 2)
    local run_field = 'r:' .. member
    local lookup = {run_field, 'i:' .. key}
    local tool_start = order == 'tool_start'
    local first_key = tool_start and 21 or 18
    for i = first_key, #ARGV do lookup[#lookup + 1] = 'i:' .. cjson.decode(ARGV[i]) end
    local last_removal = #lookup
    if tool_start then lookup[#lookup + 1] = 'i:' .. ARGV[18] end
    local state = live_metadata(unpack(lookup))
    if state[1] == '' or state[2] ~= incarnation or state[3] ~= binding
        or state[4] ~= owner or owner == '' then
        return {'stale_binding'}
    end
    local rev, count, bytes = unsigned(state[5]), unsigned(state[6]), unsigned(state[7])
    if not rev or not count or not bytes then return {'unavailable'} end
    local remove_first = order == '1'
    local next_item = cjson.decode(encoded)
    local starting = next_item.kind == 'model_attempt'
    local removed, removed_bytes, removes_put_key = {}, 0, false
    -- Use the same JSON key bytes for the removal event and the exact
    -- document budget. Decode only for hash lookup, never re-encode in Lua.
    local encoded_keys = {}
    for i = 3, last_removal do
        local candidate = string.sub(lookup[i], 3)
        local old = state[7 + i]
        if old then
            local ok, prior = pcall(cjson.decode, old)
            if not ok or type(prior) ~= 'table' or prior.key ~= candidate
                or prior.run_id ~= next_item.run_id or prior.step ~= next_item.step then
                return {'unavailable'}
            end
            if starting then
                if prior.kind ~= 'tool_call'
                    and (prior.kind ~= 'text' and prior.kind ~= 'thinking' and prior.kind ~= 'model_attempt'
                         and prior.kind ~= 'model_tool_evidence' and prior.kind ~= 'model_retry_wait'
                         or type(prior.attempt) ~= 'number' or prior.attempt >= next_item.attempt) then
                    return {'stale_binding'}
                end
            elseif prior.kind ~= 'model_attempt' or prior.attempt ~= next_item.attempt
                or prior.started_at ~= next_item.started_at then
                return {'stale_binding'}
            end
            removed[#removed + 1] = lookup[i]
            local encoded_key = ARGV[first_key + i - 3]
            encoded_keys[#encoded_keys + 1] = encoded_key
            removed_bytes = removed_bytes + #old + #encoded_key + 1
            removes_put_key = removes_put_key or candidate == key
        end
    end
    if (removes_put_key and not remove_first)
        or (not removes_put_key and state[9]) then
        -- The ordinary path handles replacing, or reapplying, an existing Put.
        return {'fallback'}
    end
    if tool_start and (#removed ~= 1 or state[7 + #lookup] or next_item.kind ~= 'model_tool_evidence') then
        return {'fallback'}
    end

    local run_count = unsigned(state[8] or '0')
    if not run_count or run_count < #removed or count < run_count or bytes < removed_bytes then
        return {'unavailable'}
    end
    entry_bytes, max_rev, max_items, max_document =
        tonumber(entry_bytes), tonumber(max_rev), tonumber(max_items), tonumber(max_document)
    local put_payload = '{"op":"put","item":' .. encoded .. '}'
    local remove_payload = #removed > 0 and '{"op":"remove","keys":[' .. table.concat(encoded_keys, ',') .. ']}' or nil
    local events = {}
    local function plan(payload, event_nonce, count_delta, byte_delta)
        if not payload then return true end
        rev, count, bytes = rev + 1, count + count_delta, bytes + byte_delta
        local revision = string.format('%.0f', rev)
        -- Same snapshot size rule as the Rust transition. Check each event so
        -- the atomic path respects the original intermediate document limits.
        if rev > max_rev or count > max_items
            or 19 + #revision + bytes + math.max(count - 1, 0) > max_document
            or #payload > max_document then
            return false
        end
        events[#events + 1] = {revision, event_nonce, payload}
        return true
    end
    local function plan_put() return plan(put_payload, put_nonce, 1, entry_bytes) end
    local function plan_remove() return plan(remove_payload, remove_nonce, -#removed, -removed_bytes) end
    local fits
    if remove_first then fits = plan_remove() and plan_put()
    else fits = plan_put() and plan_remove() end
    if fits and tool_start then
        -- The private put still consumed its own revision and capacity. Its
        -- nonce is available for the visible call; publish only remove + put.
        events = {events[2]}
        fits = plan('{"op":"put","item":' .. ARGV[19] .. '}', put_nonce, 1, tonumber(ARGV[20]))
    end
    if not fits then return {'fallback'} end
    if not can_publish_live(put_payload) then return {'unavailable'} end
    if active > 0 then
        local version_kind = redis.call('TYPE', versions).ok
        if version_kind ~= 'none' and version_kind ~= 'hash' then return {'unavailable'} end
    end

    -- Redis cannot roll back an accepted removal when the subsequent
    -- preview fails. Preserve that prefix for Stop and for new readers.
    local function store_prefix()
        redis.call('HDEL', progress, removed[1])
        redis.call('HSET', progress, 'i:' .. key, encoded, 'etag', etag,
            'rev', events[1][1], 'count', count - 1, 'bytes', bytes - tonumber(ARGV[20]))
        notify()
    end
    local result = {'skipped'}
    if active > 0 then
        -- The first tool delta is private Stop evidence. The following
        -- removal publishes the final live revision, so no reader needs the
        -- private put in its stream. Keep both effects in the Stop snapshot.
        if not tool_start and next_item.kind == 'model_tool_evidence' and not remove_first and remove_payload then
            local removal = events[2]
            result = publish_live(removal[1], removal[2], retained, max_bytes, removal[3])
        else
            result = publish_events('live', events[1], events[2], retained, max_bytes, tool_start and store_prefix or nil)
        end
    end
    if #removed > 0 then redis.call('HDEL', progress, unpack(removed)) end
    local fields = {'i:' .. key, encoded, run_field, run_count - #removed + (tool_start and 2 or 1),
        'etag', etag, 'rev', events[#events][1], 'count', count, 'bytes', bytes}
    if tool_start then
        fields[#fields + 1] = 'i:' .. ARGV[18]
        fields[#fields + 1] = ARGV[19]
    end
    redis.call('HSET', progress, unpack(fields))
    if run_count == 0 then redis.call('ZADD', directory, 0, member) end
    -- Activation made this writer's hash persistent; HSET preserves it.
    if active > 0 then notify() end
    -- A reasoning transition can append the removal last. The next CAS
    -- must start from the final revision, not the put event's revision.
    if tool_start or next_item.kind == 'text' or next_item.kind == 'thinking' then
        return {'inserted', events[#events][1], tostring(count), tostring(bytes), unpack(result)}
    end
    return result
end

if op == 'live_items_commit' or op == 'live_remove_unwatched' or op == 'live_ready_step' then
    local expected, etag, incarnation, binding, owner, revision, nonce, retained, max_bytes,
        event, member, count, bytes, change, key, item = unpack(ARGV, 2)
    -- A new reader requires a docs cue before removal. The unwatched
    -- operation has no stream keys and must never take a publishing path.
    local ready = op == 'live_ready_step'
    local terminal = (op == 'live_remove_unwatched' or ready) and change == 'terminal'
    local capture = terminal or ((op == 'live_remove_unwatched' or ready) and change == 'capture')
    local first_removal = ready and 21 or (capture and 18 or 16)
    local next_version, expiry
    if terminal then
        next_version, expiry = ARGV[first_removal], ARGV[first_removal + 1]
        first_removal = first_removal + 2
    end
    if ready and not capture then return {'conflict'} end
    if op == 'live_remove_unwatched' and not capture and (active > 0 or change ~= 'remove') then
        return {'conflict'}
    end
    if capture then change = 'remove' end
    local run_field = 'r:' .. member
    local state = change == 'remove' and live_metadata(run_field) or live_metadata(run_field, 'i:' .. key)
    local run_count, prior = tonumber(state[8] or '0'), state[9]
    state[8], state[9] = nil, nil
    local same_writer = state[2] == incarnation and state[3] == binding and state[4] == owner and owner ~= ''
    local inserting = change == 'insert'
    if inserting then
        if state[1] == '' or not same_writer then return {'stale_binding'} end
        local previous_rev, previous_count, previous_bytes = unsigned(state[5]), unsigned(state[6]), unsigned(state[7])
        -- Rust reserved the full revision width in the document budget. Adding
        -- a new entry also contributes one separator per previous entry.
        if prior or not previous_rev or not previous_count or not previous_bytes
            or previous_rev >= tonumber(ARGV[18]) or previous_count >= tonumber(ARGV[19])
            or previous_bytes + previous_count > tonumber(ARGV[20]) then
            if prior then state[#state + 1] = prior end
            table.insert(state, 1, 'loaded')
            return state
        end
        revision = string.format('%.0f', previous_rev + 1)
        count = previous_count + 1
        bytes = previous_bytes + tonumber(bytes)
    elseif change == 'put' and ARGV[18] == 'preview' then
        if state[1] == '' or not same_writer then return {'stale_binding'} end
        -- Only a matching, acknowledged base can replace the preliminary read.
        -- Return the current input on a miss, before publishing or writing.
        if state[1] ~= expected or state[5] ~= ARGV[19] or state[6] ~= ARGV[20]
            or state[7] ~= ARGV[21] or prior ~= ARGV[22] then
            if prior then state[#state + 1] = prior end
            table.insert(state, 1, 'loaded')
            return state
        end
    elseif state[1] ~= expected or not same_writer then
        return {'conflict'}
    end
    if capture then
        -- A complete acknowledged version: seven metadata fields, one Run,
        -- and exactly the items this consumer owns. A mismatch writes nothing.
        local n = #ARGV - first_removal + 1
        if n < 1 or n > 2 or run_count ~= n or state[5] ~= ARGV[16]
            or tonumber(state[6]) ~= n or state[7] ~= ARGV[17]
            or redis.call('HLEN', progress) ~= 8 + n then return {'conflict'} end
        for i = first_removal, #ARGV do
            if redis.call('HEXISTS', progress, 'i:' .. ARGV[i]) ~= 1 then return {'conflict'} end
        end
        if active > 0 and not ready then return {'watched'} end
    end
    local put_event = inserting or change == 'put_event'
    local puts_item = change == 'put' or put_event
    if put_event and active > 0 then
        -- The item is already JSON encoded. Keep its bytes and the existing
        -- event envelope without a Lua JSON round trip.
        event = '{"op":"put","item":' .. item .. '}'
    end
    if not can_publish_live(event) then return {'unavailable'} end
    local next_run_count = run_count
    if puts_item then
        if inserting or not prior then next_run_count = run_count + 1 end
    elseif change == 'remove' then
        next_run_count = run_count - (#ARGV - first_removal + 1)
        if next_run_count < 0 then return {'unavailable'} end
    else
        return {'unavailable'}
    end

    local result = {'skipped'}
    if active > 0 and ready then
        result = publish_events('docs_batch', {ARGV[18], ARGV[19], ARGV[20]},
            {revision, nonce, event}, retained, max_bytes)
        if result[1] == 'docs_only' then return result end
    elseif active > 0 then
        result = publish_live(revision, nonce, retained, max_bytes, event)
    end
    local fields = {'etag', etag, 'rev', revision, 'count', count, 'bytes', bytes}
    if puts_item then
        fields[#fields + 1] = 'i:' .. key
        fields[#fields + 1] = item
    else
        local removed = {}
        for i = first_removal, #ARGV do removed[#removed + 1] = 'i:' .. ARGV[i] end
        if next_run_count == 0 then removed[#removed + 1] = run_field end
        redis.call('HDEL', progress, unpack(removed))
    end
    if next_run_count == 0 then
        redis.call('ZREM', directory, member)
    elseif next_run_count ~= run_count then
        fields[#fields + 1] = run_field
        fields[#fields + 1] = next_run_count
        if run_count == 0 then redis.call('ZADD', directory, 0, member) end
    end
    if terminal then
        -- Rotate the binding only after both records were accepted. No
        -- delayed progress under the old writer can resurrect the Run.
        fields[#fields + 1] = 'version'
        fields[#fields + 1] = next_version
        fields[#fields + 1] = 'owner'
        fields[#fields + 1] = ''
    end
    redis.call('HSET', progress, unpack(fields))
    if terminal then redis.call('PEXPIRE', progress, expiry) end
    if active > 0 then notify() end
    if inserting and ARGV[21] == 'preview' then
        return {'inserted', revision, tostring(count), tostring(bytes), unpack(result)}
    end
    return result
end

if op == 'live_commit' then
    local expected, etag, incarnation, binding, owner, removed,
        version, nonce, retained, max_bytes, event, empty_ttl, members, count, bytes,
        retired_run, docs_rev, docs_nonce, expected_incarnation,
        expected_binding, expected_owner, model_only = unpack(ARGV, 2)
    if redis.call('HGET', progress, 'etag') ~= expected then return {'conflict'} end

    if not can_publish_live(event) then return {'unavailable'} end
    local watched = active > 0 and event ~= ''
    local previous, next_members = {}, {}
    for _, field in ipairs(redis.call('HKEYS', progress)) do
        if string.sub(field, 1, 2) == 'r:' then previous[string.sub(field, 3)] = true end
    end
    for _, row in ipairs(cjson.decode(members)) do next_members[row[1]] = row[2] end
    local keys = cjson.decode(removed)
    if retired_run then
        -- Recheck the Run and writer captured before reading SQL.
        if not previous[retired_run] or event == '' then return {'conflict'} end
        local actual = redis.call('HMGET', progress, 'incarnation', 'version', 'owner')
        if actual[1] ~= expected_incarnation or actual[2] ~= expected_binding
            or actual[3] ~= expected_owner then
            return {'conflict'}
        end
        if model_only == '1' then
            -- The writer remains active even when its last model item is removed.
            if incarnation ~= actual[1] or binding ~= actual[2] or owner ~= actual[3] then
                return {'conflict'}
            end
        elseif next_members[retired_run] then
            return {'conflict'}
        end
    end

    local result, docs_bytes = {'skipped'}, nil
    if watched then
        if retired_run and docs_rev ~= '' then
            local last_docs = redis.call('HGET', versions, 'docs')
            local cue = docs_rev
            if last_docs and tonumber(last_docs) > tonumber(cue) then cue = last_docs end
            docs_bytes = append('docs', cue, docs_nonce, retained, max_bytes)[2]
        end
        result = publish_live(version, nonce, retained, max_bytes, event)
    end

    redis.call('HSET', progress, 'etag', etag, 'incarnation', incarnation, 'version', binding,
        'owner', owner, 'rev', version, 'count', count, 'bytes', bytes)
    for _, key in ipairs(keys) do redis.call('HDEL', progress, 'i:' .. key) end
    if empty_ttl == '' then
        redis.call('PERSIST', progress)
    else
        redis.call('PEXPIRE', progress, empty_ttl)
    end
    for member in pairs(previous) do
        if not next_members[member] then
            redis.call('HDEL', progress, 'r:' .. member)
            redis.call('ZREM', directory, member)
        end
    end
    for member, count in pairs(next_members) do
        redis.call('HSET', progress, 'r:' .. member, count)
        if not previous[member] then redis.call('ZADD', directory, 0, member) end
    end
    if watched then notify() end
    if retired_run then
        return {'retired', docs_bytes or '0', result[2] or '0'}
    end
    return result
end

local lease = ARGV[2]
if op == 'release' then
    local removed = redis.call('ZREM', leases, lease)
    redis.call('DEL', lease_key)
    if removed == 1 then
        if active == 1 then
            redis.call('DEL', leases, stream, versions)
        else
            update_expiry()
        end
    end
    return {'released'}
end

if op == 'renew' then
    if not redis.call('ZSCORE', leases, lease) or redis.call('EXISTS', lease_key) == 0 then
        return {'expired'}
    end
    if redis.call('EXISTS', stream) == 0 then return {'unavailable'} end
    local lease_deadline = now + tonumber(ARGV[3])
    redis.call('ZADD', leases, lease_deadline, lease)
    redis.call('SET', lease_key, '1')
    redis.call('PEXPIREAT', lease_key, lease_deadline)
    update_expiry()
    return {'renewed'}
end

if op == 'read' then
    local id, nonce, count, seen, max_page = unpack(ARGV, 3)
    -- Include the cursor in the same bounded range as its successors. A
    -- recreated stream can reuse an ID but not the original event nonce.
    local rows = id ~= '' and redis.call('XRANGE', stream, id, '+', 'COUNT', tonumber(count) + 1) or {}
    local anchor = rows[1]
    if not anchor and redis.call('EXISTS', stream) == 0 then return {'unavailable'} end
    if not anchor or anchor[1] ~= id or anchor[2][1] ~= 'nonce' or anchor[2][2] ~= nonce then
        return {'cursor_expired'}
    end
    table.remove(rows, 1)
    -- Consecutive revision hints can coalesce. Payloads (including live
    -- removals) must retain their exact positions and order. Stop at a change
    -- of representation and never retain an oversized event behind another.
    local latest_docs, page, bytes = nil, {}, 0
    for _, row in ipairs(rows) do
        local fields = row[2]
        if fields[1] ~= 'nonce' or fields[3] ~= 'kind' or fields[5] ~= 'rev' then
            return {'unavailable'}
        end
        local kind = fields[4]
        if (kind == 'live' or kind == 'docs_batch' or kind == 'process_directory') and fields[7] == 'payload' then
            if latest_docs then break end
            local size = record_bytes(fields) + #row[1]
            if #page > 0 and bytes + size > tonumber(max_page) then break end
            bytes = bytes + size
            page[#page + 1] = kind
            page[#page + 1] = row[1]
            page[#page + 1] = fields[2]
            page[#page + 1] = fields[6]
            page[#page + 1] = fields[8]
        elseif kind == 'docs' then
            if #page > 0 then break end
            latest_docs = {'docs', row[1], fields[2], fields[6]}
        else
            return {'unavailable'}
        end
    end
    if latest_docs or #page > 0 then
        local multi = #page > 5
        local result = latest_docs or page
        local last_id = latest_docs and result[2] or result[#result - 3]
        if #rows < tonumber(count) and rows[#rows][1] == last_id
            and (redis.call('HGET', versions, 'refresh') or '') == seen then
            table.insert(result, 1, 'at_tail')
        end
        if multi then table.insert(result, 1, 'page') end
        return result
    end
    local refresh = redis.call('HGET', versions, 'refresh') or ''
    if refresh ~= seen then return {'check_store', refresh} end
    return {'idle'}
end

return {'unavailable'}
