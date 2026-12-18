-- Extract container metadata dynamically from Docker's log path and
-- Docker json-file `attrs` labels without hardcoding application names
-- or mounting the privileged /var/run/docker.sock.
function enrich_container_metadata(tag, timestamp, record)
    local path = record["log_file_path"]
    if type(path) == "string" then
        local cid = string.match(path, "/containers/([0-9a-f]+)/")
        if cid ~= nil then
            record["container_id"] = string.sub(cid, 1, 64)
        end
        record["log_file_path"] = nil
    end

    local attrs = record["attrs"]
    if type(attrs) == "table" then
        if attrs["com.clm.collect"] ~= nil then
            record["clm_collect"] = tostring(attrs["com.clm.collect"])
        end
        if attrs["com.clm.service"] ~= nil then
            record["container_service"] = tostring(attrs["com.clm.service"])
        end
        if attrs["com.clm.env"] ~= nil then
            record["container_env"] = tostring(attrs["com.clm.env"])
        end
    end

    return 1, timestamp, record
end
