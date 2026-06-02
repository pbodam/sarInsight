def generate_summary(report):
    """
    Analyze all parsed sections and return categorized analytical findings.
    Returns {'critical': [...], 'warning': [...], 'healthy': [...]}.
    Findings are interpretive sentences — not raw data repeats.
    """

    critical = []
    warning  = []
    healthy  = []

    # ── OVERVIEW ──────────────────────────────────────────────────────────────
    overview = report.get("overview", {})
    if overview:
        mode = overview.get("selinux_mode", "").lower()
        if "permissive" in mode:
            warning.append(
                "SELinux is in Permissive mode — policies are logged but not enforced, "
                "leaving the system without mandatory access controls."
            )
        elif "disabled" in mode:
            warning.append(
                "SELinux is disabled — the system is running without any mandatory "
                "access control framework."
            )
        elif "enforcing" in mode:
            healthy.append("SELinux is active and enforcing access control policies.")

    # ── HARDWARE ──────────────────────────────────────────────────────────────
    hardware = report.get("hardware", {})
    if hardware:
        corrupted = hardware.get("hardware_corrupted", "0 kB")
        try:
            val = int(str(corrupted).split()[0])
            if val > 0:
                critical.append(
                    f"Hardware-corrupted memory reported ({corrupted}) — this indicates "
                    "physical RAM failure and requires immediate hardware investigation."
                )
        except (ValueError, IndexError, TypeError):
            pass

    # ── STORAGE ───────────────────────────────────────────────────────────────
    storage = report.get("storage", {})
    if storage:
        crit_fs, warn_fs = [], []
        for fs in storage.get("filesystems", []):
            try:
                pct = int(str(fs.get("use_pct", "0%")).rstrip("%"))
                mp  = fs.get("mountpoint") or fs.get("device", "")
                if pct >= 90:
                    crit_fs.append(f"{mp} ({pct}%)")
                elif pct >= 75:
                    warn_fs.append(f"{mp} ({pct}%)")
            except (ValueError, TypeError):
                pass

        if crit_fs:
            critical.append(
                f"Critical disk space on {', '.join(crit_fs)} — these filesystems are "
                "near capacity and risk causing service failures if they fill up."
            )
        if warn_fs:
            warning.append(
                f"Disk usage is elevated on {', '.join(warn_fs)} — these filesystems "
                "should be monitored and cleaned up proactively."
            )
        if not crit_fs and not warn_fs and storage.get("filesystems"):
            healthy.append(
                "All monitored filesystems have healthy free space with no capacity concerns."
            )

    # ── NETWORK ───────────────────────────────────────────────────────────────
    network = report.get("network", {})
    if network:
        down = [
            i.get("interface", "")
            for i in network.get("interfaces", [])
            if i.get("state", "").upper() == "DOWN"
        ]
        if down:
            warning.append(
                f"Network interface(s) in DOWN state: {', '.join(down)} — "
                "confirm these are intentionally disabled."
            )

        stats = network.get("protocol_stats", {})
        try:
            retx = int(str(stats.get("tcp_retransmits", "0")).replace(",", ""))
            if retx > 100000:
                warning.append(
                    f"High cumulative TCP retransmit count ({retx:,}) — indicates "
                    "network congestion or packet loss has occurred since boot."
                )
        except (ValueError, TypeError):
            pass

        try:
            resets = int(str(stats.get("tcp_resets_sent", "0")).replace(",", ""))
            if resets > 50000:
                warning.append(
                    f"Elevated TCP resets sent ({resets:,}) — may point to connection "
                    "handling issues or scanning activity."
                )
        except (ValueError, TypeError):
            pass

    # ── PERFORMANCE ───────────────────────────────────────────────────────────
    perf = report.get("performance", {})
    if perf:

        # CPU snapshot
        cpu_snap = perf.get("cpu_snapshot", {})
        try:
            blocked = int(cpu_snap.get("procs_blocked", "0") or "0")
            if blocked >= 5:
                critical.append(
                    f"{blocked} processes were in uninterruptible D-state sleep at "
                    "collection time — a strong indicator of I/O subsystem saturation "
                    "or a storage bottleneck."
                )
            elif blocked > 0:
                warning.append(
                    f"{blocked} process(es) were blocked in D-state at collection time "
                    "— monitor for storage latency issues."
                )
        except (ValueError, TypeError):
            pass

        try:
            iowait = float(str(cpu_snap.get("iowait_pct", "0%")).rstrip("%"))
            if iowait >= 10:
                critical.append(
                    f"CPU I/O wait was critically high at collection time ({iowait:.1f}%) "
                    "— the system was spending significant CPU time waiting on storage, "
                    "confirming a disk bottleneck."
                )
            elif iowait >= 5:
                warning.append(
                    f"CPU I/O wait was elevated at collection time ({iowait:.1f}%) "
                    "— storage performance is impacting overall throughput."
                )
        except (ValueError, TypeError):
            pass

        # CPU historical
        cpu_hist = perf.get("cpu_historical", {})
        try:
            avg_idle = float(cpu_hist.get("avg_idle", "100") or "100")
            if avg_idle < 10:
                critical.append(
                    f"CPU was severely saturated over the monitoring period — average "
                    f"idle was only {avg_idle:.1f}%, indicating a sustained CPU bottleneck."
                )
            elif avg_idle < 30:
                warning.append(
                    f"CPU utilization was historically high — average idle of {avg_idle:.1f}% "
                    "leaves limited headroom for load spikes."
                )
            elif avg_idle >= 70:
                healthy.append(
                    "CPU utilization was consistently low over the monitoring period "
                    "with ample idle headroom."
                )
        except (ValueError, TypeError):
            pass

        try:
            avg_iow = float(cpu_hist.get("avg_iowait", "0") or "0")
            if avg_iow >= 5:
                warning.append(
                    f"Average I/O wait of {avg_iow:.2f}% over the SAR period confirms "
                    "storage latency has been a recurring constraint on this system."
                )
        except (ValueError, TypeError):
            pass

        # Run queue
        rq = perf.get("runqueue", {})
        try:
            peak_rq = float(rq.get("peak_runq", "0") or "0")
            if peak_rq > 10:
                warning.append(
                    f"Run queue peaked at {peak_rq:.0f} — more runnable processes than "
                    "available CPUs at that moment, indicating a CPU saturation event."
                )
        except (ValueError, TypeError):
            pass

        try:
            bc = int(rq.get("blocked_count", "0") or "0")
            if bc > 50:
                warning.append(
                    f"D-state blocking events were recorded {bc} times during the "
                    "monitoring window — recurring I/O blocking is a persistent concern."
                )
        except (ValueError, TypeError):
            pass

        # Memory
        mem_snap = perf.get("memory_snapshot", {})
        try:
            oom = int(str(mem_snap.get("oom_kills", "0")).replace(",", ""))
            if oom > 0:
                critical.append(
                    f"The OOM killer was invoked {oom} time(s) — processes were "
                    "forcibly terminated due to memory exhaustion. Investigate memory "
                    "usage patterns and consider adding RAM or swap."
                )
        except (ValueError, TypeError):
            pass

        if str(mem_snap.get("swap", "")).lower() == "not enabled":
            warning.append(
                "Swap is not configured — while acceptable with sufficient RAM, its "
                "absence increases the risk of OOM kills if memory demand spikes."
            )

        mem_hist = perf.get("memory_historical", {})
        try:
            peak_commit = float(mem_hist.get("peak_commit_pct", "0") or "0")
            if peak_commit >= 80:
                critical.append(
                    f"Memory over-commitment peaked at {peak_commit:.1f}% — the system "
                    "committed far more memory than physically available, significantly "
                    "raising the risk of OOM conditions."
                )
            elif peak_commit >= 60:
                warning.append(
                    f"Memory commit ratio peaked at {peak_commit:.1f}% — a large portion "
                    "of virtual memory has been allocated; watch for OOM risk under sustained load."
                )
        except (ValueError, TypeError):
            pass

        # Disk latency
        high_lat = []
        for d in perf.get("disk_historical", []):
            try:
                if float(d.get("avg_latency", "0") or "0") > 30:
                    high_lat.append(
                        f"{d['device']} ({d['avg_latency']} ms avg, "
                        f"{d.get('peak_latency','?')} ms peak)"
                    )
            except (ValueError, TypeError):
                pass
        if high_lat:
            warning.append(
                f"Elevated average disk I/O latency on {', '.join(high_lat)} — "
                "sustained high latency is consistent with the D-state blocking and "
                "elevated I/O wait observed on this system."
            )

        # IRQ imbalance
        imbalanced = [r["irq"] for r in perf.get("interrupts", []) if r.get("imbalanced")]
        if len(imbalanced) >= 5:
            warning.append(
                f"IRQ imbalance detected on {len(imbalanced)} interrupt lines — "
                "every affected IRQ is pinned to a single CPU, creating hotspots "
                "that can cause latency and reduce throughput on multi-core workloads."
            )
        elif imbalanced:
            warning.append(
                f"IRQ imbalance detected on {len(imbalanced)} interrupt line(s) — "
                "interrupt load is not spread evenly across CPUs."
            )

        # D-state processes
        dstate = perf.get("top_processes", {}).get("dstate", [])
        if len(dstate) >= 3:
            cmds = ", ".join(
                p.get("command", "").split()[0] for p in dstate[:3] if p.get("command")
            )
            critical.append(
                f"{len(dstate)} D-state processes were present at collection time "
                f"(including {cmds}) — all blocked on I/O, corroborating evidence "
                "of storage subsystem pressure."
            )
        elif dstate:
            warning.append(
                f"{len(dstate)} D-state process(es) were present at collection time "
                "— I/O waits observed at the process level."
            )

        # Swap paging activity
        pg = perf.get("paging", {})
        try:
            swpin  = int(str(pg.get("pswpin",  "0")).replace(",", ""))
            swpout = int(str(pg.get("pswpout", "0")).replace(",", ""))
            if swpin > 0 or swpout > 0:
                critical.append(
                    "Swap paging activity detected — the kernel has moved memory pages "
                    "to/from disk, indicating real RAM pressure that directly degrades "
                    "application performance."
                )
        except (ValueError, TypeError):
            pass

        try:
            majflt = int(str(pg.get("pgmajfault", "0")).replace(",", ""))
            if majflt > 10000:
                warning.append(
                    f"Significant major page fault count ({majflt:,}) — major faults "
                    "require disk reads and can introduce noticeable latency."
                )
        except (ValueError, TypeError):
            pass

    # ── OVERALL HEALTH ────────────────────────────────────────────────────────
    if not critical and not warning and not healthy:
        healthy.append(
            "No significant issues detected across the analyzed sections. "
            "The system appears to be operating within normal parameters."
        )
    elif not critical and not warning:
        healthy.append(
            "Overall system health looks good — no warnings or critical conditions found."
        )

    return {"critical": critical, "warning": warning, "healthy": healthy}
