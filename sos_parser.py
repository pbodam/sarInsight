import os

from sos_sections.hardware import build_hardware
from sos_sections.network import build_network
from sos_sections.overview import build_overview
from sos_sections.performance import build_performance
from sos_sections.storage import build_storage
from sos_sections.summary import generate_summary


def generate_sos_summary(sos_path, selected_sections):
    report = {}

    sos_commands = os.path.join(sos_path, "sos_commands")
    proc_path = os.path.join(sos_path, "proc")

    original_sections = set(selected_sections)
    if "summary" in original_sections:
        selected_sections = original_sections | {
            "overview", "hardware", "storage", "network", "performance"
        }

    if "overview" in selected_sections:
        report["overview"] = build_overview(sos_path, sos_commands, proc_path)

    if "hardware" in selected_sections:
        report["hardware"] = build_hardware(sos_path, sos_commands, proc_path)

    if "storage" in selected_sections:
        report["storage"] = build_storage(sos_path, sos_commands, proc_path)

    if "network" in selected_sections:
        report["network"] = build_network(sos_path, sos_commands, proc_path)

    if "performance" in selected_sections:
        report["performance"] = build_performance(sos_path, sos_commands, proc_path)

    if "summary" in original_sections:
        report["summary"] = generate_summary(report)

    for _sec in ("overview", "hardware", "storage", "network", "performance"):
        if _sec not in original_sections:
            report.pop(_sec, None)

    return report

