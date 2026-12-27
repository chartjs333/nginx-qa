"""Summarize Docker stats JSON-lines working-set samples; not process RSS."""
import json
import re
import sys

UNITS = {"B": 1 / 1048576, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "TiB": 1048576,
         "kB": 1000 / 1048576, "MB": 1000000 / 1048576, "GB": 1000000000 / 1048576}
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def summarize(lines):
    result = {}
    for line in lines:
        try:
            row = json.loads(ANSI.sub("", line).strip())
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict) or not isinstance(row.get("MemUsage"), str) or not row.get("Name"):
            continue
        match = re.fullmatch(r"([0-9.]+)\s*(B|KiB|MiB|GiB|TiB|kB|MB|GB)", row["MemUsage"].split("/")[0].strip())
        if not match:
            continue
        amount = float(match[1]) * UNITS[match[2]]
        entry = result.setdefault(row["Name"], {"samples": 0, "peak_working_set_mib": 0})
        entry["samples"] += 1
        entry["peak_working_set_mib"] = round(max(entry["peak_working_set_mib"], amount), 3)
    return result


if __name__ == "__main__":
    for path in sys.argv[1:]:
        with open(path, encoding="utf-8") as handle:
            result = summarize(handle)
        if not result:
            raise SystemExit(f"No usable Docker memory samples in {path}")
        print(json.dumps({"sample_file": path, "services": result}))
