-- util.lua — string helpers, timestamps, deep copy and retry (noisy stdlib).

local util = {}

function util.trim(s)
    return (s:gsub("^%s*(.-)%s*$", "%1"))
end

function util.starts_with(s, prefix)
    return s:sub(1, #prefix) == prefix
end

function util.ends_with(s, suffix)
    if #suffix == 0 then return true end
    return s:sub(-#suffix) == suffix
end

function util.split(s, sep)
    sep = sep or "%s"
    local parts = {}
    for part in string.gmatch(s, "([^" .. sep .. "]+)") do
        parts[#parts + 1] = part
    end
    return parts
end

function util.timestamp()
    return os.time() * 1000
end

function util.deep_copy(t)
    local seen = {}
    local function copy(value)
        if type(value) ~= "table" then return value end
        if seen[value] then return seen[value] end
        local out = {}
        seen[value] = out
        for k, v in pairs(value) do
            out[copy(k)] = copy(v)
        end
        return out
    end
    return copy(t)
end

function util.retry(fn, attempts, delay_ms)
    attempts = attempts or 1
    delay_ms = delay_ms or 0
    local last_err
    for _ = 1, attempts do
        local ok, result = pcall(fn)
        if ok then return result end
        last_err = result
        if delay_ms > 0 then
            local deadline = os.clock() + delay_ms / 1000
            while os.clock() < deadline do end
        end
    end
    error(last_err, 0)
end

return util
