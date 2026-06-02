import os

from sos_sections.common import extract_value, read_file_content
from sos_sections.performance import _meminfo_gb


def build_overview(sos_path, sos_commands, proc_path):
    hostname = read_file_content(os.path.join(sos_commands, "host", "hostname"))
    os_release = read_file_content(os.path.join(sos_path, "etc", "redhat-release"))
    proc_version = read_file_content(os.path.join(proc_path, "sys", "kernel", "osrelease"))
    cpuinfo = read_file_content(os.path.join(proc_path, "cpuinfo"))
    meminfo = read_file_content(os.path.join(proc_path, "meminfo"))
    lscpu = read_file_content(os.path.join(sos_commands, "processor", "lscpu"))
    sestatus = read_file_content(os.path.join(sos_commands, "selinux", "sestatus_-b"))
    cmdline = read_file_content(os.path.join(proc_path, "cmdline"))
    grub = read_file_content(os.path.join(sos_path, "etc", "default", "grub"))
    last_reboot = read_file_content(os.path.join(sos_commands, "login", "last_-F_reboot"))
    uptime = read_file_content(os.path.join(sos_commands, "host", "uptime"))
    sos_collected = read_file_content(os.path.join(sos_commands, "date", "date"))

    return {
        "hostname": hostname,
        "sos_collected_time": sos_collected,
        "os": os_release,
        "kernel": proc_version,
        "architecture": extract_value(r"Architecture:\s+(.*)", lscpu),
        "selinux_status": extract_value(r"SELinux status:\s+(.*)", sestatus),
        "selinux_mode": extract_value(r"Current mode:\s+(.*)", sestatus),
        "cpu_model": extract_value(r"model name\s+:\s+(.*)", cpuinfo),
        "logical_processors": extract_value(r"^CPU\(s\):\s+(.*)", lscpu),
        "cpu_cores": extract_value(r"Core\(s\) per socket:\s+(.*)", lscpu),
        "sockets": extract_value(r"Socket\(s\):\s+(.*)", lscpu),
        "cpu_flags": extract_value(r"^Flags:\s+(.*)", lscpu),
        "memory_total": _meminfo_gb(meminfo, "MemTotal"),
        "last_reboot": last_reboot.splitlines()[0] if last_reboot != "Not Found" else "N/A",
        "uptime": uptime,
        "kernel_cmdline": cmdline,
        "grub_config": grub,
    }

