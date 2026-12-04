-- Готовит снимок загруженных в QUIK сделок текущей сессии по запросу Python.
-- Читает all_trades с начала, применяет правила отбора RTS и MIX из export_ticks.lua
-- и публикует снимок или статус в spool\reconcile рядом со скриптом.
-- Пример запуска: добавьте и запустите reconcile_ticks.lua в QUIK, затем выполните
-- .\.venv\Scripts\python.exe .\reconcile_ticks.py --once или --watch.

local running = true
local connection_generation = 0
local ready_status = {ready = true, ready_ri = true, ready_mx = true}

-- Возвращает идентификатор запроса из файла path, если он ещё доступен и имеет ожидаемый формат.
local function read_request(path)
    local file = io.open(path, "rb")
    if not file then
        return nil
    end
    local token = file:read("*l")
    file:close()
    token = token and token:gsub("\r$", "")
    if token and #token == 32 and token:match("^[0-9a-f]+$") then
        return token
    end
end

-- Сверяет число строк total и подписи first_key и last_key по правилам rules.
local function table_matches(rules, total, first_key, last_key)
    return getNumberOf("all_trades") >= total
        and first_key == rules.trade_key(getItem("all_trades", 0))
        and last_key == rules.trade_key(getItem("all_trades", total - 1))
end

-- Записывает в file сделки по rules, обновляет known и excluded, возвращает статус запроса request с token.
local function write_history(file, rules, known, excluded, request, token)
    if isConnected() ~= 1 then
        return "offline"
    end
    local generation = connection_generation
    local total = getNumberOf("all_trades")
    if total == 0 then
        return "waiting"
    end
    local contracts, ready = rules.refresh_contracts(known)
    if excluded.RI and excluded.MX then
        return "incomplete"
    end
    local ri = ready.RI and not excluded.RI
    local mx = ready.MX and not excluded.MX
    if not ri and not mx then
        return "waiting"
    end
    local status = ri and (mx and "ready" or "ready_ri") or "ready_mx"
    assert(file:write(token, "\t", status, "\n"))
    local first_key = rules.trade_key(getItem("all_trades", 0))
    local last_key = rules.trade_key(getItem("all_trades", total - 1))
    if not first_key or not last_key then
        return "changed"
    end

    local count = 0
    for first = 0, total - 1, rules.scan_size do
        if read_request(request) ~= token then
            return "cancelled"
        end
        if not running or generation ~= connection_generation or isConnected() ~= 1 then
            return "offline"
        end
        local rows = {}
        for index = first, math.min(total, first + rules.scan_size) - 1 do
            local trade = getItem("all_trades", index)
            if not trade then
                return "changed"
            end
            local root = trade.class_code == rules.class_code and rules.contract_root(trade.sec_code)
            if (root == "RI" and ri) or (root == "MX" and mx) then
                local stamp = trade.datetime and rules.trade_timestamp(trade.datetime)
                local front = stamp and rules.front_contract(contracts[root], stamp)
                if not stamp or not front or not known[root][trade.sec_code] then
                    if not stamp or known[root][trade.sec_code]
                        or not rules.remember_contract(known, root, trade.sec_code) then
                        excluded[root] = true
                    end
                    return table_matches(rules, total, first_key, last_key) and "retry" or "changed"
                end
                if front == trade.sec_code then
                    rows[#rows + 1] = rules.encode_trade(trade, stamp)
                end
            end
        end
        if #rows > 0 then
            assert(file:write(table.concat(rows, "\n"), "\n"))
            count = count + #rows
        end
        sleep(1)
    end
    if not running or generation ~= connection_generation or isConnected() ~= 1 then
        return "offline"
    end
    if not table_matches(rules, total, first_key, last_key) then
        return "changed"
    end
    return count > 0 and status or "waiting"
end

-- Готовит снимок для token по правилам rules, проверяет request и публикует результат в directory.
-- Возвращает true после публикации или отмены запроса.
local function publish_snapshot(directory, request, token, rules, known)
    local temporary = directory .. "snapshot.part"
    local target = directory .. "snapshot.tsv"
    local file, status
    local excluded = {}
    repeat
        file = io.open(temporary, "wb")
        if not file then
            return false
        end
        local ok
        ok, status = pcall(write_history, file, rules, known, excluded, request, token)
        local closed = file:close()
        if not ok or not closed then
            status = "error"
        end
    until status ~= "retry" or read_request(request) ~= token

    if read_request(request) ~= token then
        os.remove(temporary)
        return true
    end
    if not ready_status[status] then
        file = io.open(temporary, "wb")
        if not file then
            os.remove(temporary)
            return false
        end
        local written = file:write(token, "\t", status, "\n")
        local closed = file:close()
        if not written or not closed then
            os.remove(temporary)
            return false
        end
    end

    if read_request(request) ~= token then
        os.remove(temporary)
        return true
    end
    if os.rename(temporary, target) then
        return true
    end
    os.remove(target)
    local renamed = os.rename(temporary, target)
    if not renamed then
        os.remove(temporary)
    end
    return renamed == true
end

-- Ждёт запросов сверки и сохраняет известные даты экспирации между ответами.
function main()
    local root = getScriptPath() .. "\\"
    local rules = assert(loadfile(root .. "export_ticks.lua"))("reconcile_ticks_rules")
    local directory = root .. "spool\\reconcile\\"
    local request = directory .. "request.txt"
    local known = {RI = {}, MX = {}}
    local previous
    while running do
        local token = read_request(request)
        if token and token ~= previous and publish_snapshot(directory, request, token, rules, known) then
            previous = token
        end
        sleep(250)
    end
end

-- Помечает разрыв связи, чтобы отменить снимок, даже если QUIK уже подключился снова.
function OnDisconnected()
    connection_generation = connection_generation + 1
end

-- Запрашивает остановку после завершения чтения текущего блока и возвращает лимит ожидания в мс.
function OnStop()
    running = false
    return 5000
end
