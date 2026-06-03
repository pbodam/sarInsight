import datetime
import os
import re

from sos_sections.common import extract_value, find_sos_file, read_file_content

def parse_diskstats(text):

    if not text or text == "Not Found":
        return []

    fields = [
        "major", "minor", "device",
        "reads", "reads_merged", "sectors_read", "ms_read",
        "writes", "writes_merged", "sectors_written", "ms_write",
        "ios_in_progress", "ms_io", "weighted_ms_io"
    ]
    rows = []

    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 14:
            continue
        row = {fields[i]: parts[i] for i in range(len(fields))}
        rows.append(row)

    return rows


def parse_proc_stat(text):

    if not text or text == "Not Found":
        return {}

    result = {
        "user_pct": "N/A", "system_pct": "N/A", "idle_pct": "N/A",
        "iowait_pct": "N/A", "irq_pct": "N/A", "softirq_pct": "N/A",
        "steal_pct": "N/A", "procs_running": "N/A", "procs_blocked": "N/A",
        "ctxt_total": "N/A", "boot_time": "N/A"
    }

    for line in text.splitlines():
        parts = line.split()
        if not parts:
            continue

        if parts[0] == "cpu" and len(parts) >= 8:
            try:
                user    = int(parts[1])
                nice    = int(parts[2])
                system  = int(parts[3])
                idle    = int(parts[4])
                iowait  = int(parts[5]) if len(parts) > 5 else 0
                irq     = int(parts[6]) if len(parts) > 6 else 0
                softirq = int(parts[7]) if len(parts) > 7 else 0
                steal   = int(parts[8]) if len(parts) > 8 else 0
                total   = user + nice + system + idle + iowait + irq + softirq + steal
                if total == 0:
                    continue
                result["user_pct"]    = f"{(user + nice) / total * 100:.2f}%"
                result["system_pct"]  = f"{system / total * 100:.2f}%"
                result["idle_pct"]    = f"{idle / total * 100:.2f}%"
                result["iowait_pct"]  = f"{iowait / total * 100:.2f}%"
                result["irq_pct"]     = f"{irq / total * 100:.2f}%"
                result["softirq_pct"] = f"{softirq / total * 100:.2f}%"
                result["steal_pct"]   = f"{steal / total * 100:.2f}%"
            except (ValueError, IndexError):
                pass

        elif parts[0] == "procs_running":
            result["procs_running"] = parts[1] if len(parts) > 1 else "N/A"

        elif parts[0] == "procs_blocked":
            result["procs_blocked"] = parts[1] if len(parts) > 1 else "N/A"

        elif parts[0] == "ctxt" and len(parts) > 1:
            try:
                result["ctxt_total"] = f"{int(parts[1]):,}"
            except ValueError:
                result["ctxt_total"] = parts[1]

        elif parts[0] == "btime" and len(parts) > 1:
            try:
                ts = int(parts[1])
                result["boot_time"] = (
                    datetime.datetime.utcfromtimestamp(ts)
                    .strftime("%Y-%m-%d %H:%M UTC")
                )
            except (ValueError, OSError):
                result["boot_time"] = parts[1]

    return result


def parse_vmstat(text):

    if not text or text == "Not Found":
        return {}

    keys = {
        "pgpgin", "pgpgout", "pswpin", "pswpout",
        "pgmajfault", "pgfault", "oom_kill", "thp_fault_alloc"
    }

    result = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] in keys:
            try:
                result[parts[0]] = f"{int(parts[1]):,}"
            except ValueError:
                result[parts[0]] = parts[1]

    for k in keys:
        result.setdefault(k, "N/A")

    return result


def parse_interrupts(text):

    if not text or text == "Not Found":
        return []

    lines = text.splitlines()
    if not lines:
        return []

    rows = []
    for line in lines[1:]:
        parts = line.split()
        if not parts:
            continue

        irq = parts[0].rstrip(":")
        counts = []
        desc_start = 1
        for i, p in enumerate(parts[1:], 1):
            if p.isdigit():
                counts.append(int(p))
                desc_start = i + 1
            else:
                break

        if not counts:
            continue

        total = sum(counts)
        desc  = " ".join(parts[desc_start:])[:60] if desc_start < len(parts) else ""

        imbalanced = False
        if total > 10000 and len(counts) > 1:
            if max(counts) / total > 0.90:
                imbalanced = True

        rows.append({
            "irq":         irq,
            "total":       f"{total:,}",
            "description": desc,
            "imbalanced":  imbalanced
        })

    rows.sort(key=lambda r: int(r["total"].replace(",", "")), reverse=True)
    return rows[:15]


def parse_softirqs(text):

    if not text or text == "Not Found":
        return []

    lines = text.splitlines()
    if not lines:
        return []

    rows = []
    for line in lines[1:]:
        parts = line.split()
        if not parts:
            continue
        name   = parts[0].rstrip(":")
        counts = []
        for p in parts[1:]:
            try:
                counts.append(int(p))
            except ValueError:
                pass
        if counts:
            rows.append({"type": name, "total": f"{sum(counts):,}"})

    rows.sort(key=lambda r: int(r["total"].replace(",", "")), reverse=True)
    return rows


def _sar_extract(text, *header_keywords):
    """Return (headers, rows) for the SAR section whose header contains all keywords."""

    lines   = text.splitlines()
    headers = []
    rows    = []
    in_sec  = False

    for line in lines:
        stripped = line.strip()

        if not stripped:
            in_sec = False
            continue

        if stripped.startswith("Linux"):
            continue

        parts = stripped.split()
        if not parts:
            continue

        # Detect section header
        if all(kw in stripped for kw in header_keywords):
            has_alpha = any(
                not p.replace(".", "").replace("-", "").replace(
                    ":", "").replace("%", "").replace("/", "").replace(
                    "_", "").isdigit()
                for p in parts
            )
            if has_alpha:
                in_sec = True
                idx = 0
                if re.match(r"\d{2}:\d{2}:\d{2}", parts[0]):
                    idx = 2 if len(parts) > 1 and parts[1] in ("AM", "PM") else 1
                headers = parts[idx:]
                continue

        if not in_sec:
            continue

        is_avg = parts[0] == "Average:"

        if is_avg:
            time_str  = "Average"
            val_start = 1
        elif re.match(r"\d{2}:\d{2}:\d{2}", parts[0]):
            if len(parts) > 1 and parts[1] in ("AM", "PM"):
                time_str  = parts[0] + " " + parts[1]
                val_start = 2
            else:
                time_str  = parts[0]
                val_start = 1
        else:
            continue

        values = parts[val_start:]
        if not values:
            continue

        row = {"_time": time_str, "_is_avg": is_avg}
        for i, h in enumerate(headers):
            row[h] = values[i] if i < len(values) else ""

        rows.append(row)

    return headers, rows


def _flt(val):
    try:
        return float(val or 0)
    except (ValueError, TypeError):
        return 0.0


def parse_sar_cpu(text):

    if not text or text == "Not Found":
        return {}

    _, rows = _sar_extract(text, "%user", "%system", "%idle")

    data = [r for r in rows if not r["_is_avg"] and r.get("CPU", r.get("cpu", "")) == "all"]
    avg  = next((r for r in rows if r["_is_avg"] and r.get("CPU", r.get("cpu", "")) == "all"), None)

    if not data and not avg:
        return {}

    result = {"sample_count": len(data)}

    if avg:
        result["avg_user"]   = avg.get("%user",   "N/A")
        result["avg_system"] = avg.get("%system", "N/A")
        result["avg_idle"]   = avg.get("%idle",   "N/A")
        result["avg_iowait"] = avg.get("%iowait", "N/A")
        result["avg_steal"]  = avg.get("%steal",  "N/A")
        result["avg_irq"]    = avg.get("%irq",    avg.get("%irq",  "N/A"))

    if data:
        pu = max(data, key=lambda r: _flt(r.get("%user")))
        pi = max(data, key=lambda r: _flt(r.get("%iowait")))
        ps = max(data, key=lambda r: _flt(r.get("%steal")))
        mi = min(data, key=lambda r: _flt(r.get("%idle", "100")))

        result["peak_user"]        = pu.get("%user",   "N/A")
        result["peak_user_time"]   = pu["_time"]
        result["peak_iowait"]      = pi.get("%iowait", "N/A")
        result["peak_iowait_time"] = pi["_time"]
        result["peak_steal"]       = ps.get("%steal",  "N/A")
        result["peak_steal_time"]  = ps["_time"]
        result["min_idle"]         = mi.get("%idle",   "N/A")
        result["min_idle_time"]    = mi["_time"]

        if "%irq" in data[0]:
            pr = max(data, key=lambda r: _flt(r.get("%irq")))
            result["peak_irq"]      = pr.get("%irq", "N/A")
            result["peak_irq_time"] = pr["_time"]

    return result


def parse_sar_memory(text):

    if not text or text == "Not Found":
        return {}

    _, rows = _sar_extract(text, "%memused", "kbmemfree")

    data = [r for r in rows if not r["_is_avg"]]
    avg  = next((r for r in rows if r["_is_avg"]), None)

    if not data and not avg:
        return {}

    result = {}

    if avg:
        result["avg_mem_used_pct"] = avg.get("%memused", "N/A")
        result["avg_commit_pct"]   = avg.get("%commit",  "N/A")

    if data:
        pm = max(data, key=lambda r: _flt(r.get("%memused")))
        pc = max(data, key=lambda r: _flt(r.get("%commit", "0")))
        pd = max(data, key=lambda r: _flt(r.get("kbdirty",  "0")))
        result["peak_mem_used_pct"]  = pm.get("%memused", "N/A")
        result["peak_mem_used_time"] = pm["_time"]
        result["peak_commit_pct"]    = pc.get("%commit",  "N/A")
        result["peak_commit_time"]   = pc["_time"]
        result["peak_dirty_kb"]      = pd.get("kbdirty",  "N/A")
        result["peak_dirty_time"]    = pd["_time"]

        swap_rows = [r for r in data if _flt(r.get("%swpused", "0")) > 0]
        result["avg_swap_pct"] = (
            f"{sum(_flt(r.get('%swpused', '0')) for r in data) / len(data):.2f}%"
            if data else "0.0%"
        )

    return result


def parse_sar_runqueue(text):

    if not text or text == "Not Found":
        return {}

    _, rows = _sar_extract(text, "runq-sz", "ldavg-1")

    data = [r for r in rows if not r["_is_avg"]]
    avg  = next((r for r in rows if r["_is_avg"]), None)

    if not data and not avg:
        return {}

    result = {}

    if avg:
        result["avg_runq"]   = avg.get("runq-sz",  "N/A")
        result["avg_load1"]  = avg.get("ldavg-1",  "N/A")
        result["avg_load5"]  = avg.get("ldavg-5",  "N/A")
        result["avg_load15"] = avg.get("ldavg-15", "N/A")

    if data:
        pr = max(data, key=lambda r: _flt(r.get("runq-sz")))
        result["peak_runq"]       = pr.get("runq-sz", "N/A")
        result["peak_runq_time"]  = pr["_time"]

        blocked = [r for r in data if _flt(r.get("blocked", "0")) > 0]
        result["blocked_count"] = str(len(blocked))
        if blocked:
            pb = max(blocked, key=lambda r: _flt(r.get("blocked")))
            result["peak_blocked"]      = pb.get("blocked", "N/A")
            result["peak_blocked_time"] = pb["_time"]
        else:
            result["peak_blocked"]      = "0"
            result["peak_blocked_time"] = "—"

    return result


def parse_sar_paging(text):

    if not text or text == "Not Found":
        return {}

    _, rows = _sar_extract(text, "pgpgin/s", "pgpgout/s")

    data = [r for r in rows if not r["_is_avg"]]
    avg  = next((r for r in rows if r["_is_avg"]), None)

    result = {}

    if avg:
        result["avg_pgpgout_s"] = avg.get("pgpgout/s", "N/A")

    if data:
        pm = max(data, key=lambda r: _flt(r.get("majflt/s", "0")))
        result["peak_majflt_s"]    = pm.get("majflt/s", "N/A")
        result["peak_majflt_time"] = pm["_time"]

    return result


def parse_sar_disk_hist(text):

    if not text or text == "Not Found":
        return []

    _, rows = _sar_extract(text, "DEV", "tps")

    # Collect per-device data rows
    devices = {}
    for r in rows:
        dev = r.get("DEV", r.get("dev", ""))
        if not dev or dev in ("DEV", "IFACE"):
            continue
        if dev not in devices:
            devices[dev] = {"data": [], "avg": None}
        if r["_is_avg"]:
            devices[dev]["avg"] = r
        else:
            devices[dev]["data"].append(r)

    result = []
    for dev, d in devices.items():
        avg  = d["avg"]
        data = d["data"]
        if not avg and not data:
            continue

        src = avg or {}
        row = {
            "device":        dev,
            "avg_tps":       src.get("tps",    "N/A"),
            "avg_write_kbs": src.get("wkB/s",  src.get("wr-kB/s", "N/A")),
            "avg_latency":   src.get("await",  "N/A"),
            "avg_queue":     src.get("aqu-sz", src.get("await-qu", src.get("avgqu-sz", "N/A"))),
            "peak_latency":  "N/A",
            "peak_time":     "—",
        }

        if data:
            pk = max(data, key=lambda r: _flt(r.get("await", "0")))
            row["peak_latency"] = pk.get("await", "N/A")
            row["peak_time"]    = pk["_time"]

        result.append(row)

    return result


def parse_sar_ctxsw(text):

    if not text or text == "Not Found":
        return {}

    _, rows = _sar_extract(text, "cswch/s", "proc/s")

    data = [r for r in rows if not r["_is_avg"]]
    avg  = next((r for r in rows if r["_is_avg"]), None)

    result = {}

    if avg:
        result["avg_cswch_s"] = avg.get("cswch/s", "N/A")

    if data:
        pk = max(data, key=lambda r: _flt(r.get("cswch/s", "0")))
        result["peak_cswch_s"] = pk.get("cswch/s", "N/A")
        result["peak_time"]    = pk["_time"]

    return result


def parse_ps_top(text):

    if not text or text == "Not Found":
        return {"by_cpu": [], "dstate": []}

    by_cpu  = []
    dstate  = []

    for line in text.splitlines():
        parts = line.split(None, 10)
        if len(parts) < 11:
            continue

        # Skip header
        if parts[0] in ("USER", "UID"):
            continue

        try:
            user    = parts[0]
            pid     = parts[1]
            cpu_pct = float(parts[2])
            mem_pct = parts[3]
            stat    = parts[7]
            cmd     = parts[10].strip()
        except (ValueError, IndexError):
            continue

        # Strip forest-format leading spaces/backslashes for command
        cmd_clean = cmd.lstrip(" \\_|`/").strip()

        entry = {
            "pid":     pid,
            "user":    user,
            "cpu_pct": f"{cpu_pct:.1f}%",
            "mem_pct": f"{mem_pct}%",
            "stat":    stat,
            "command": cmd_clean[:80]
        }

        by_cpu.append((cpu_pct, entry))

        # D-state: STAT starts with D
        if stat.startswith("D"):
            dstate.append(entry)

    by_cpu.sort(key=lambda x: x[0], reverse=True)
    return {
        "by_cpu":  [e for _, e in by_cpu[:10]],
        "dstate":  dstate[:20]
    }


def _meminfo_gb(text, key):
    m = re.search(rf"^{key}:\s+(\d+)\s+kB", text, re.MULTILINE)
    if not m:
        return "N/A"
    kb = int(m.group(1))
    if kb >= 1024 * 1024:
        return f"{kb / 1024 / 1024:.1f} GiB"
    if kb >= 1024:
        return f"{kb / 1024:.1f} MiB"
    return f"{kb} KB"


def _meminfo_raw(text, key):
    m = re.search(rf"^{key}:\s+(\d+)", text, re.MULTILINE)
    return m.group(1) if m else "N/A"


def build_performance(sos_path, sos_commands, proc_path):
    proc_stat_raw = read_file_content(os.path.join(proc_path, "stat"))
    vmstat_raw = read_file_content(os.path.join(proc_path, "vmstat"))
    interrupts_raw = read_file_content(os.path.join(proc_path, "interrupts"), max_lines=300)
    softirqs_raw = read_file_content(os.path.join(proc_path, "softirqs"))
    diskstats_raw = read_file_content(os.path.join(proc_path, "diskstats"))
    meminfo_perf = read_file_content(os.path.join(proc_path, "meminfo"))
    cpuinfo_perf = read_file_content(os.path.join(proc_path, "cpuinfo"))
    lscpu_perf = read_file_content(os.path.join(sos_commands, "processor", "lscpu"))

    ps_raw = read_file_content(
        find_sos_file(os.path.join(sos_commands, "process"), "ps_auxfwww"),
        max_lines=500,
    )
    if ps_raw == "Not Found":
        ps_raw = read_file_content(
            find_sos_file(os.path.join(sos_commands, "process"), "ps_auxwww"),
            max_lines=500,
        )

    sar_raw = read_file_content(os.path.join(sos_commands, "sar", "sar"))

    mem_total_kb = int(_meminfo_raw(meminfo_perf, "MemTotal") or 0)
    mem_free_kb = int(_meminfo_raw(meminfo_perf, "MemFree") or 0)
    mem_buf_kb = int(_meminfo_raw(meminfo_perf, "Buffers") or 0)
    mem_cac_kb = int(_meminfo_raw(meminfo_perf, "Cached") or 0)
    mem_used_kb = mem_total_kb - mem_free_kb - mem_buf_kb - mem_cac_kb
    mem_used_pct = f"{mem_used_kb / mem_total_kb * 100:.1f}%" if mem_total_kb else "N/A"
    swap_total = _meminfo_raw(meminfo_perf, "SwapTotal")
    swap_status = (
        "Not enabled"
        if swap_total in ("N/A", "0")
        else _meminfo_gb(meminfo_perf, "SwapTotal")
    )

    vm_parsed = parse_vmstat(vmstat_raw)
    sar_paging = parse_sar_paging(sar_raw)

    return {
        "cpu_snapshot": parse_proc_stat(proc_stat_raw),
        "cpu_historical": parse_sar_cpu(sar_raw),
        "cpu_info": (
            extract_value(r"model name\s+:\s+(.*)", cpuinfo_perf)
            + " — "
            + extract_value(r"^CPU\(s\):\s+(.*)", lscpu_perf)
            + " vCPUs, "
            + extract_value(r"Socket\(s\):\s+(.*)", lscpu_perf)
            + " sockets, "
            + extract_value(r"Core\(s\) per socket:\s+(.*)", lscpu_perf)
            + " core/socket"
        ),
        "runqueue": parse_sar_runqueue(sar_raw),
        "memory_snapshot": {
            "total_ram": _meminfo_gb(meminfo_perf, "MemTotal"),
            "used": (
                f"{mem_used_kb / 1024 / 1024:.1f} GiB ({mem_used_pct})"
                if mem_total_kb
                else "N/A"
            ),
            "cached": _meminfo_gb(meminfo_perf, "Cached"),
            "dirty": _meminfo_gb(meminfo_perf, "Dirty"),
            "writeback": _meminfo_gb(meminfo_perf, "Writeback"),
            "slab": _meminfo_gb(meminfo_perf, "Slab"),
            "swap": swap_status,
            "anon_huge_pages": _meminfo_gb(meminfo_perf, "AnonHugePages"),
            "oom_kills": vm_parsed.get("oom_kill", "N/A"),
        },
        "memory_historical": parse_sar_memory(sar_raw),
        "paging": {
            "pgpgin": vm_parsed.get("pgpgin", "N/A"),
            "pgpgout": vm_parsed.get("pgpgout", "N/A"),
            "pswpin": vm_parsed.get("pswpin", "N/A"),
            "pswpout": vm_parsed.get("pswpout", "N/A"),
            "pgmajfault": vm_parsed.get("pgmajfault", "N/A"),
            "pgfault": vm_parsed.get("pgfault", "N/A"),
            "oom_kill": vm_parsed.get("oom_kill", "N/A"),
            "thp_fault_alloc": vm_parsed.get("thp_fault_alloc", "N/A"),
            "avg_pgpgout_s": sar_paging.get("avg_pgpgout_s", "N/A"),
            "peak_majflt_s": sar_paging.get("peak_majflt_s", "N/A"),
            "peak_majflt_time": sar_paging.get("peak_majflt_time", "—"),
        },
        "disk_cumulative": parse_diskstats(diskstats_raw),
        "disk_historical": parse_sar_disk_hist(sar_raw),
        "context_switches": parse_sar_ctxsw(sar_raw),
        "interrupts": parse_interrupts(interrupts_raw),
        "softirqs": parse_softirqs(softirqs_raw),
        "top_processes": parse_ps_top(ps_raw),
    }

