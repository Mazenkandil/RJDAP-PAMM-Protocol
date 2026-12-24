-- rjdap.lua - Wireshark dissector for RJDAP-PAMM v1 (UDP port 9000)
-- Usage:  wireshark -X lua_script:rjdap.lua capture.pcap
--         tshark -X lua_script:rjdap.lua -r capture.pcap -Y rjdap
-- Or copy into the Wireshark personal plugins folder.

local p = Proto("rjdap", "RJDAP-PAMM Reliable Job Dispatch & Aggregation Protocol")

local types = { [1]="INIT", [2]="INIT_ACK", [3]="HEARTBEAT", [4]="HEARTBEAT_ACK",
                [5]="DATA", [6]="TASK_RESULT", [7]="ACK_RESULT", [8]="TASK_NACK" }
local reasons = { [1]="stale_epoch", [2]="unknown_task", [3]="malformed" }

local f = p.fields
f.magic   = ProtoField.uint16("rjdap.magic", "Magic", base.HEX)
f.version = ProtoField.uint8 ("rjdap.version", "Version")
f.type    = ProtoField.uint8 ("rjdap.type", "Message Type", base.DEC, types)
f.task    = ProtoField.uint32("rjdap.task", "Task ID")
f.worker  = ProtoField.uint16("rjdap.worker", "Worker ID")
f.attempt = ProtoField.uint16("rjdap.attempt", "Attempt / HB seq")
f.fidx    = ProtoField.uint16("rjdap.frag_index", "Fragment Index")
f.fcnt    = ProtoField.uint16("rjdap.frag_count", "Fragment Count")
f.plen    = ProtoField.uint16("rjdap.len", "Payload Length")
f.crc     = ProtoField.uint32("rjdap.crc", "Checksum (CRC32)", base.HEX)
f.epoch   = ProtoField.uint16("rjdap.epoch", "Worker Epoch")
f.rstart  = ProtoField.uint32("rjdap.range_start", "Range start")
f.rend    = ProtoField.uint32("rjdap.range_end", "Range end")
f.target  = ProtoField.bytes ("rjdap.target", "Target SHA-256")
f.mcount  = ProtoField.uint16("rjdap.match_count", "Match count")
f.match   = ProtoField.uint32("rjdap.match", "Match")
f.hbint   = ProtoField.uint16("rjdap.hb_interval", "Heartbeat interval (ms)")
f.reason  = ProtoField.uint8 ("rjdap.nack_reason", "NACK reason", base.DEC, reasons)

function p.dissector(buf, pinfo, tree)
    if buf:len() < 24 or buf(0,2):uint() ~= 0x5244 then return 0 end
    pinfo.cols.protocol = "RJDAP"
    local t = tree:add(p, buf(), "RJDAP-PAMM")
    local mt = buf(3,1):uint()
    t:add(f.magic, buf(0,2)); t:add(f.version, buf(2,1)); t:add(f.type, buf(3,1))
    t:add(f.task, buf(4,4)); t:add(f.worker, buf(8,2)); t:add(f.attempt, buf(10,2))
    t:add(f.fidx, buf(12,2)); t:add(f.fcnt, buf(14,2)); t:add(f.plen, buf(16,2))
    t:add(f.crc, buf(18,4)); t:add(f.epoch, buf(22,2))
    local pl = buf:len() - 24
    if mt == 5 and pl == 40 then
        t:add(f.rstart, buf(24,4)); t:add(f.rend, buf(28,4)); t:add(f.target, buf(32,32))
    elseif mt == 6 and pl >= 2 and buf(14,2):uint() == 1 then
        local n = buf(24,2):uint(); t:add(f.mcount, buf(24,2))
        for i = 0, n - 1 do if 26 + 4*i + 4 <= buf:len() then t:add(f.match, buf(26 + 4*i, 4)) end end
    elseif mt == 3 and pl == 2 then t:add(f.hbint, buf(24,2))
    elseif mt == 8 and pl == 1 then t:add(f.reason, buf(24,1)) end
    pinfo.cols.info = string.format("%-13s task=%d worker=%d attempt=%d epoch=%d",
        types[mt] or tostring(mt), buf(4,4):uint(), buf(8,2):uint(), buf(10,2):uint(), buf(22,2):uint())
    return buf:len()
end

DissectorTable.get("udp.port"):add(9000, p)
