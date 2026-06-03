import glob
import os
import re


def read_file_content(file_path, max_lines=200):

    try:
        with open(file_path, "r", errors="ignore") as f:
            lines = f.readlines()
            return "".join(lines[:max_lines]).strip()

    except:
        return "Not Found"


def find_sos_file(directory, prefix):
    """Return path for a SOS command file by exact name or prefix glob fallback."""
    exact = os.path.join(directory, prefix)
    if os.path.isfile(exact):
        return exact
    matches = sorted(glob.glob(os.path.join(directory, prefix + "*")))
    return matches[0] if matches else exact


def extract_value(pattern, text, default="N/A"):

    match = re.search(pattern, text, re.MULTILINE)

    if match:
        return match.group(1).strip()

    return default

