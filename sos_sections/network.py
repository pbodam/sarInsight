import os
import re

from sos_sections.common import find_sos_file, read_file_content

def parse_ip_link(text):

    if not text or text == "Not Found":
        return []

    interfaces = []
    current = None
    rx_next = False
    tx_next = False

    for line in text.splitlines():

        iface_match = re.match(
            r"^\d+:\s+(\S+?)[@:].*mtu\s+(\d+).*state\s+(\S+)",
            line
        )
        if iface_match:
            if current:
                interfaces.append(current)
            current = {
                "interface":  iface_match.group(1),
                "mtu":        iface_match.group(2),
                "state":      iface_match.group(3),
                "mac":        "",
                "rx_bytes":   "", "rx_packets": "",
                "rx_errors":  "", "rx_dropped": "",
                "tx_bytes":   "", "tx_packets": "",
                "tx_errors":  "", "tx_dropped": ""
            }
            rx_next = tx_next = False
            continue

        if current is None:
            continue

        mac_match = re.match(r"\s+link/\S+\s+([0-9a-f:]{17})", line)
        if mac_match:
            current["mac"] = mac_match.group(1)

        if re.match(r"\s+RX:", line):
            rx_next = True
            tx_next = False
            continue

        if re.match(r"\s+TX:", line):
            tx_next = True
            rx_next = False
            continue

        parts = line.split()
        if rx_next and len(parts) >= 4:
            current["rx_bytes"]   = parts[0]
            current["rx_packets"] = parts[1]
            current["rx_errors"]  = parts[2]
            current["rx_dropped"] = parts[3]
            rx_next = False
        elif tx_next and len(parts) >= 4:
            current["tx_bytes"]   = parts[0]
            current["tx_packets"] = parts[1]
            current["tx_errors"]  = parts[2]
            current["tx_dropped"] = parts[3]
            tx_next = False

    if current:
        interfaces.append(current)

    return interfaces


def parse_ip_address(text):

    if not text or text == "Not Found":
        return []

    interfaces = []
    current = None

    for line in text.splitlines():

        m = re.match(
            r"^\d+:\s+(\S+?)[@:]?\s+<([^>]*)>.*mtu\s+(\d+).*state\s+(\S+)",
            line
        )
        if m:
            if current:
                interfaces.append(current)
            current = {
                "interface": m.group(1),
                "mtu":       m.group(3),
                "state":     m.group(4),
                "mac":       "",
                "ip":        "",
                "prefix":    "",
                "virtio":    ""
            }
            continue

        if current is None:
            continue

        mac_m = re.match(r"\s+link/\S+\s+([0-9a-f:]{17})", line)
        if mac_m:
            current["mac"] = mac_m.group(1)

        virtio_m = re.match(r"^\s+(virtio\d+)\s*$", line)
        if virtio_m:
            current["virtio"] = virtio_m.group(1)

        inet_m = re.match(r"\s+inet\s+(\d+\.\d+\.\d+\.\d+)/(\d+)", line)
        if inet_m:
            current["ip"]     = inet_m.group(1)
            current["prefix"] = "/" + inet_m.group(2)

    if current:
        interfaces.append(current)

    return interfaces


def parse_net_dev(text):

    if not text or text == "Not Found":
        return []

    rows = []

    for line in text.splitlines()[2:]:
        if ":" not in line:
            continue
        iface, stats = line.split(":", 1)
        parts = stats.split()
        if len(parts) < 16:
            continue
        rows.append({
            "interface":  iface.strip(),
            "rx_bytes":   parts[0],
            "rx_packets": parts[1],
            "rx_errors":  parts[2],
            "rx_drops":   parts[3],
            "tx_bytes":   parts[8],
            "tx_packets": parts[9],
            "tx_errors":  parts[10],
            "tx_drops":   parts[11]
        })

    return rows


def parse_ip_neigh(text):

    if not text or text == "Not Found":
        return []

    rows = []

    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        mac = ""
        if "lladdr" in parts:
            idx = parts.index("lladdr")
            mac = parts[idx + 1] if idx + 1 < len(parts) else ""
        rows.append({
            "ip":     parts[0],
            "device": parts[2] if len(parts) > 2 else "",
            "mac":    mac,
            "state":  parts[-1]
        })

    return rows


def parse_ip_route(text):

    if not text or text == "Not Found":
        return []

    KEY_PROTOS   = {"kernel", "dhcp", "static", "boot"}
    SPECIAL_DEST = ("blackhole", "unreachable", "prohibit", "throw")

    rows = []

    for line in text.splitlines():
        parts = line.split()
        if not parts:
            continue

        def get_after(keyword):
            return (
                parts[parts.index(keyword) + 1]
                if keyword in parts and parts.index(keyword) + 1 < len(parts)
                else ""
            )

        dest  = parts[0]
        proto = get_after("proto")

        # Keep only: default route, kernel/dhcp/static routes, and
        # special policy routes (blackhole, unreachable, etc.)
        # This filters out noisy BGP/bird pod-CIDR routes (e.g. Calico)
        is_key = (
            dest == "default"
            or proto in KEY_PROTOS
            or dest.startswith(SPECIAL_DEST)
        )

        if not is_key:
            continue

        rows.append({
            "destination": dest,
            "gateway":     get_after("via"),
            "device":      get_after("dev"),
            "proto":       proto,
            "metric":      get_after("metric")
        })

    return rows


def parse_netstat_s(text):

    if not text or text == "Not Found":
        return {}

    # Each entry lists alternative patterns to handle wording differences
    # across RHEL versions and net-tools vs ss-based output
    patterns = {
        "tcp_retransmits": [
            r"(\d+)\s+segments retransmitted",
            r"(\d+)\s+segment[s]?\s+retransmit",
        ],
        "tcp_failed_connects": [
            r"(\d+)\s+failed connection attempts?",
            r"(\d+)\s+connection attempts failed",
        ],
        "tcp_resets_sent": [
            r"(\d+)\s+resets? sent",
            r"(\d+)\s+reset[s]?\s+sent",
        ],
        "tcp_resets_received": [
            r"(\d+)\s+resets? received",
            r"(\d+)\s+reset[s]?\s+received",
        ],
        "udp_receive_errors": [
            r"(\d+)\s+packet\s+receive\s+errors?",
            r"(\d+)\s+receive\s+buffer\s+errors?",
        ],
        "ip_discarded": [
            r"(\d+)\s+incoming packets discarded",
            r"(\d+)\s+packet[s]?\s+discarded",
        ],
        "ip_invalid_addresses": [
            r"(\d+)\s+with invalid addresses?",
            r"(\d+)\s+invalid\s+address",
        ],
    }

    result = {}
    for key, pattern_list in patterns.items():
        matched = None
        for pattern in pattern_list:
            m = re.search(pattern, text, re.IGNORECASE)
            if m:
                matched = m.group(1)
                break
        result[key] = matched if matched else "0"

    return result


_SS_WELL_KNOWN = {
    ("sshd",              "22"):  ("sshd",             "SSH"),
    ("kubelet",        "10250"):  ("kubelet",          "Kubelet API"),
    ("kubelet",        "10248"):  ("kubelet",          "Kubelet Healthz"),
    ("kube-proxy",     "10249"):  ("kube-proxy",       "kube-proxy Metrics"),
    ("kube-proxy",     "10256"):  ("kube-proxy",       "kube-proxy Healthz"),
    ("calico-node",     "9091"):  ("calico-node",      "Felix Metrics"),
    ("bird",           "60179"):  ("bird",             "BGP (BIRD)"),
    ("containerd",     "40361"):  ("containerd",       "containerd gRPC"),
    ("etcd",            "2379"):  ("etcd",             "etcd Client"),
    ("etcd",            "2380"):  ("etcd",             "etcd Peer"),
    ("kube-apiserver",  "6443"):  ("kube-apiserver",   "Kubernetes API"),
    ("kube-scheduler", "10259"):  ("kube-scheduler",   "Scheduler"),
    ("kube-controller","10257"):  ("kube-controller",  "Controller Manager"),
    ("prometheus",      "9090"):  ("prometheus",       "Prometheus"),
    ("node_exporter",   "9100"):  ("node_exporter",    "Node Exporter"),
}

_SS_PORT_ROLES = {
    "22":    "SSH",
    "80":    "HTTP",
    "443":   "HTTPS",
    "3306":  "MySQL",
    "5432":  "PostgreSQL",
    "6379":  "Redis",
    "2379":  "etcd Client",
    "2380":  "etcd Peer",
    "6443":  "Kubernetes API",
    "9090":  "Prometheus",
    "9100":  "Node Exporter",
    "10250": "Kubelet API",
    "10248": "Kubelet Healthz",
    "10249": "kube-proxy Metrics",
    "10256": "kube-proxy Healthz",
}


_SS_WELL_KNOWN = {
    ("sshd",              "22"):  ("sshd",             "SSH"),
    ("kubelet",        "10250"):  ("kubelet",          "Kubelet API"),
    ("kubelet",        "10248"):  ("kubelet",          "Kubelet Healthz"),
    ("kube-proxy",     "10249"):  ("kube-proxy",       "kube-proxy Metrics"),
    ("kube-proxy",     "10256"):  ("kube-proxy",       "kube-proxy Healthz"),
    ("calico-node",     "9091"):  ("calico-node",      "Felix Metrics"),
    ("bird",           "60179"):  ("bird",             "BGP (BIRD)"),
    ("containerd",     "40361"):  ("containerd",       "containerd gRPC"),
    ("etcd",            "2379"):  ("etcd",             "etcd Client"),
    ("etcd",            "2380"):  ("etcd",             "etcd Peer"),
    ("kube-apiserver",  "6443"):  ("kube-apiserver",   "Kubernetes API"),
    ("kube-scheduler", "10259"):  ("kube-scheduler",   "Scheduler"),
    ("kube-controller","10257"):  ("kube-controller",  "Controller Manager"),
    ("prometheus",      "9090"):  ("prometheus",       "Prometheus"),
    ("node_exporter",   "9100"):  ("node_exporter",    "Node Exporter"),
}

_SS_PORT_ROLES = {
    "22":    "SSH",
    "80":    "HTTP",
    "443":   "HTTPS",
    "3306":  "MySQL",
    "5432":  "PostgreSQL",
    "6379":  "Redis",
    "2379":  "etcd Client",
    "2380":  "etcd Peer",
    "6443":  "Kubernetes API",
    "9090":  "Prometheus",
    "9100":  "Node Exporter",
    "10250": "Kubelet API",
    "10248": "Kubelet Healthz",
    "10249": "kube-proxy Metrics",
    "10256": "kube-proxy Healthz",
}

def parse_ss_listen(text):

    if not text or text == "Not Found":
        return []

    rows = []

    for line in text.splitlines():
        if "LISTEN" not in line:
            continue
        parts = line.split()
        if len(parts) < 5:
            continue

        proto = parts[0]

        # Find local address:port by pattern — avoids depending on a
        # fixed column position which shifts with -o/-e flags
        local_addr = ""
        for part in parts[2:]:
            if re.match(r".+:\d+$", part) or re.match(r"\*:\d+$", part):
                local_addr = part
                break

        if not local_addr:
            continue

        # Extract process: try ss format first, then netstat pid/name format
        proc_m = re.search(r'users:\(\("([^"]+)"', line)
        if not proc_m:
            proc_m = re.search(r'\d+/(\S+)', line)
        process = proc_m.group(1) if proc_m else ""

        addr, _, port = local_addr.rpartition(":")

        service, role = _SS_WELL_KNOWN.get(
            (process, port),
            (process, _SS_PORT_ROLES.get(port, ""))
        )

        # Ensure service is never blank — fall back to port label or raw process
        if not service:
            service = _SS_PORT_ROLES.get(port, process)

        rows.append({
            "protocol": proto,
            "address":  addr,
            "port":     port,
            "process":  service,
            "role":     role
        })

    return rows


def parse_resolv_conf(text):

    if not text or text == "Not Found":
        return {"nameservers": [], "search": "", "options": ""}

    result = {"nameservers": [], "search": "", "options": ""}

    for line in text.splitlines():
        line = line.strip()
        if line.startswith("nameserver"):
            parts = line.split()
            if len(parts) > 1:
                result["nameservers"].append(parts[1])
        elif line.startswith("search"):
            result["search"] = " ".join(line.split()[1:])
        elif line.startswith("options"):
            result["options"] = " ".join(line.split()[1:])

    return result


def build_network(sos_path, sos_commands, proc_path):
    net_dir = os.path.join(sos_commands, "networking")

    ip_addr_raw = read_file_content(find_sos_file(net_dir, "ip_-d_address"))
    net_dev_raw = read_file_content(os.path.join(proc_path, "net", "dev"))
    ip_link_raw = read_file_content(find_sos_file(net_dir, "ip_-s_-d_link"))
    neigh_raw = read_file_content(find_sos_file(net_dir, "ip_neigh"))
    route_raw = read_file_content(find_sos_file(net_dir, "ip_route_show_table_all"))

    netstat_file = find_sos_file(net_dir, "netstat_-s")
    netstat_raw = read_file_content(netstat_file)
    if netstat_raw == "Not Found":
        netstat_raw = read_file_content(find_sos_file(net_dir, "ss_-s"))

    ss_raw = "Not Found"
    for _ss_candidate in [
        "ss_-neopa",
        "netstat_-W_-neopa",
        "ss_-tlnp",
        "netstat_-pan",
    ]:
        ss_raw = read_file_content(find_sos_file(net_dir, _ss_candidate))
        if ss_raw != "Not Found":
            break

    resolv_raw = read_file_content(os.path.join(sos_path, "etc", "resolv.conf"))
    hosts_raw = read_file_content(os.path.join(sos_path, "etc", "hosts"))
    resolv = parse_resolv_conf(resolv_raw)

    return {
        "interfaces": parse_ip_address(ip_addr_raw),
        "traffic": (
            parse_net_dev(net_dev_raw)
            if net_dev_raw != "Not Found"
            else parse_ip_link(ip_link_raw)
        ),
        "arp_table": parse_ip_neigh(neigh_raw),
        "routes": parse_ip_route(route_raw),
        "protocol_stats": parse_netstat_s(netstat_raw),
        "listening_services": parse_ss_listen(ss_raw),
        "dns_nameservers": ", ".join(resolv["nameservers"]) or "Not Found",
        "dns_search": resolv["search"] or "Not Found",
        "dns_options": resolv["options"] or "Not Found",
        "hosts": hosts_raw,
    }

