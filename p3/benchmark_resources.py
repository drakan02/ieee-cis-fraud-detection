"""Summarize the periodic samples preserved by the isolated live benchmark."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re


def memory_mib(value):
    amount, unit = re.fullmatch(r"([0-9.]+)([KMGT]?i?B)", value.split("/")[0].strip()).groups()
    scale = 1024 if "i" in unit else 1000
    return float(amount) * scale ** ("BKMGT".index(unit[0])) / 2**20


def summarize(root):
    report = json.loads((root / "result.json").read_text())
    if report["run_id"] != root.name:
        raise ValueError("resource samples do not belong to this report")
    runtime = root / "runtime" / root.name
    state = json.loads((runtime / "report.json").read_text())
    if state["run_id"] != root.name:
        raise ValueError("unexpected monitor report")
    prefix = f"p3-{root.name}-"
    peaks = Counter()
    history = Counter()
    samples = errors = 0
    containers = {}
    free = None
    available = None
    with (root / "resources.log").open() as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                errors += 1
                containers.clear()
                continue
            if "Name" in row:
                if not row["Name"].startswith(prefix):
                    raise ValueError("unexpected container in benchmark")
                containers[row["Name"]] = (memory_mib(row["MemUsage"]), float(row["CPUPerc"].rstrip("%")))
                continue
            samples += 1
            errors += int(bool(row.get("error")))
            checkpoint = row.get("checkpoint") or {}
            stats = row["stats"]
            current = {
                "ram_mib": round(sum(memory for memory, cpu in containers.values()), 2),
                "cpu_percent": round(sum(cpu for memory, cpu in containers.values()), 2),
                "local_sqlite_bytes": row["local_bytes"],
                "checkpoint_ms": checkpoint.get("end_to_end_duration", 0),
                "checkpoint_state_bytes": checkpoint.get("state_size", 0),
                "checkpoint_written_bytes": checkpoint.get("checkpointed_size", 0),
                "ack_lag_rows": max(0, stats["received"] - stats["stored"] - stats["dlq"]),
            }
            for name, value in current.items():
                peaks[name] = max(peaks[name], value)
            containers.clear()
            free = row["disk_free"] if free is None else min(free, row["disk_free"])
            if "host_available_mib" in row:
                memory = row["host_available_mib"]
                available = memory if available is None else min(available, memory)
            for name, value in row.get("history", {}).items():
                metric = name.split(".")[-1]
                history[metric] = max(history[metric], int(value))
    if not samples:
        raise ValueError("no valid monitor samples")
    return {"run_id": root.name, "samples": samples, "log_errors": errors, "peaks": dict(peaks),
            "minimum_host_available_mib": available,
            "minimum_disk_free_bytes": free, "history_max_observed": dict(history),
            "final_local_sqlite_bytes": sum(f.stat().st_size for f in runtime.glob("*.sqlite*") if f.is_file()),
            "monitor_peak_pending": state["peak_pending_observed"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", nargs="+", type=Path)
    print(json.dumps([summarize(root) for root in parser.parse_args().directories], indent=2))
