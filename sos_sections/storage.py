import os

from sos_sections.common import read_file_content

def parse_lsblk(text):

    if not text or text == "Not Found":
        return []

    lines = [l for l in text.splitlines() if l.strip()]

    if not lines:
        return []

    header = lines[0].split()
    rows = []

    for line in lines[1:]:
        parts = line.split(None, len(header) - 1)
        if not parts:
            continue
        row = {
            col: (parts[i].strip() if i < len(parts) else "")
            for i, col in enumerate(header)
        }
        rows.append(row)

    return rows


def parse_fstab(text):

    if not text or text == "Not Found":
        return []

    rows = []

    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        parts = stripped.split()
        if len(parts) >= 4:
            rows.append({
                "device":     parts[0],
                "mountpoint": parts[1],
                "fstype":     parts[2],
                "options":    parts[3],
                "dump":       parts[4] if len(parts) > 4 else "0",
                "pass":       parts[5] if len(parts) > 5 else "0"
            })

    return rows


def _kb_to_gb(kb_str):
    try:
        kb = int(kb_str)
        return f"{kb / 1024 / 1024:.1f} GB"
    except (ValueError, TypeError):
        return "N/A"


def parse_df(text):

    if not text or text == "Not Found":
        return []

    rows = []

    for line in text.splitlines()[1:]:   # skip header line
        parts = line.split()
        if len(parts) < 6:
            continue
        # Skip pseudo/virtual filesystems
        fstype_col = parts[0]
        if fstype_col in ("tmpfs", "devtmpfs", "none", "udev"):
            continue
        rows.append({
            "device":     parts[0],
            "size_gb":    _kb_to_gb(parts[1]),
            "used_gb":    _kb_to_gb(parts[2]),
            "avail_gb":   _kb_to_gb(parts[3]),
            "use_pct":    parts[4],
            "mountpoint": parts[5]
        })

    return rows


def build_storage(sos_path, sos_commands, proc_path):
    df_all = read_file_content(os.path.join(sos_commands, "filesys", "df_-al_-x_autofs"))
    lsblk = read_file_content(os.path.join(sos_commands, "block", "lsblk"))
    fstab = read_file_content(os.path.join(sos_path, "etc", "fstab"))

    disk_lvm2_dir = os.path.join(sos_commands, "lvm2")
    if os.path.isdir(disk_lvm2_dir):
        disk_pvs = read_file_content(os.path.join(disk_lvm2_dir, "pvs"))
        disk_vgs = read_file_content(os.path.join(disk_lvm2_dir, "vgs"))
        disk_lvs = read_file_content(os.path.join(disk_lvm2_dir, "lvs"))
        if disk_pvs == "Not Found":
            disk_pvs = "No physical volumes found"
        if disk_vgs == "Not Found":
            disk_vgs = "No volume groups found"
        if disk_lvs == "Not Found":
            disk_lvs = "No logical volumes found"
    else:
        disk_pvs = "LVM not configured on this system"
        disk_vgs = "LVM not configured on this system"
        disk_lvs = "LVM not configured on this system"

    disk_multipath = read_file_content(os.path.join(sos_commands, "multipath", "multipath_-ll"))
    if disk_multipath == "Not Found":
        disk_multipath = read_file_content(os.path.join(sos_commands, "block", "multipath_-ll"))
    if disk_multipath == "Not Found":
        disk_multipath = "Multipath not available or not configured"

    return {
        "filesystems": parse_df(df_all),
        "block_devices": parse_lsblk(lsblk),
        "fstab": parse_fstab(fstab),
        "lvm_physical_volumes": disk_pvs,
        "lvm_volume_groups": disk_vgs,
        "lvm_logical_volumes": disk_lvs,
        "multipath": disk_multipath,
    }
