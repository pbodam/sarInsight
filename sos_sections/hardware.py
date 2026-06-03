import os

from sos_sections.common import extract_value, read_file_content


def build_hardware(sos_path, sos_commands, proc_path):
    meminfo = read_file_content(os.path.join(proc_path, "meminfo"))
    lscpu = read_file_content(os.path.join(sos_commands, "processor", "lscpu"))
    kernel_tainted = read_file_content(os.path.join(proc_path, "sys", "kernel", "tainted"))
    scsi = read_file_content(os.path.join(proc_path, "scsi", "scsi"))

    hypervisor = extract_value(r"Hypervisor vendor:\s+(.*)", lscpu)
    return {
        "system_type": (
            "Virtual Machine (" + hypervisor + ")"
            if hypervisor != "N/A"
            else "Bare Metal"
        ),
        "kernel_taint": kernel_tainted,
        "logical_processors": extract_value(r"^CPU\(s\):\s+(.*)", lscpu),
        "physical_cores": extract_value(r"Core\(s\) per socket:\s+(.*)", lscpu),
        "sockets": extract_value(r"Socket\(s\):\s+(.*)", lscpu),
        "threads_per_core": extract_value(r"Thread\(s\) per core:\s+(.*)", lscpu),
        "cpu_flags": extract_value(r"^Flags:\s+(.*)", lscpu),
        "hugepages_total": extract_value(r"HugePages_Total:\s+(.*)", meminfo),
        "hugepage_size": extract_value(r"Hugepagesize:\s+(.*)", meminfo),
        "hardware_corrupted": extract_value(r"HardwareCorrupted:\s+(.*)", meminfo),
        "scsi_devices": scsi,
    }

