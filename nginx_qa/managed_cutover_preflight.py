"""Local-host quiescence guard; never signal PIDs obtained from legacy receipts."""
from __future__ import annotations

import os
from contextlib import closing
from pathlib import Path
import sqlite3
import re
import subprocess
import json
import sys


def _processes():
    if sys.platform == "win32":
        command = ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
                   "[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false); Get-CimInstance Win32_Process | Select-Object ProcessId,ParentProcessId,CommandLine | ConvertTo-Json -Compress"]
        result = subprocess.run(command, capture_output=True, check=True, timeout=60)
        rows = json.loads(result.stdout)
        for row in rows if isinstance(rows, list) else [rows]:
            yield int(row["ProcessId"]), int(row["ParentProcessId"]), row.get("CommandLine") or "", ""
    elif sys.platform.startswith("linux"):
        for path in Path("/proc").iterdir():
            if not path.name.isdigit():
                continue
            try:
                stat = (path / "stat").read_text().rsplit(")", 1)[1].split()
                command = (path / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
                try:
                    cwd = os.readlink(path / "cwd")
                except (FileNotFoundError, PermissionError, ProcessLookupError):
                    cwd = ""
                yield int(path.name), int(stat[1]), command, cwd
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                continue
    else:
        raise ValueError("local process verification supported on Linux and Windows only")


def verify_quiescent(database, states):
    """Check indexed owners and local processes. The source service must also be
    disabled by the operator/service manager, including restart policies.
    """
    roots, old_pids, ports = set(), set(), set()
    for state in states:
        config = state.get("runtime_config", {})
        for key in ("managed_root", "runtime_root", "pid_root"):
            if config.get(key):
                roots.add(os.path.normcase(str(Path(config[key]).absolute())))
        ports.update(row["port"] for row in state.get("port_leases",[]) if isinstance(row.get("port"),int))
        for row in state.get("processes", []):
            if isinstance(row.get("pid"), int) and row["pid"] > 0:
                old_pids.add(row["pid"])
    roots.add(os.path.normcase(str(Path(database).absolute())))
    processes = list(_processes())
    ancestors = {os.getpid()}
    parents = {p: parent for p, parent, _, _ in processes}
    current = os.getpid()
    while parents.get(current, 0) and parents[current] not in ancestors:
        current = parents[current]
        ancestors.add(current)
    matches = []
    for pid, _, cmd, cwd in processes:
        if pid in old_pids:
            matches.append({"pid": pid, "reason": "recorded-pid-still-exists"})
        elif pid not in ancestors and any(root in os.path.normcase(cmd) or
                os.path.normcase(cwd).startswith(root) for root in roots):
            matches.append({"pid": pid, "reason": "source-path-in-use"})
    listeners = listening_ports() if ports else set()
    for port in sorted(ports & listeners):
        matches.append({"port":port,"reason":"legacy-host-port-still-listening"})
    if matches:
        raise ValueError("legacy processes still present: " + json.dumps(matches, separators=(",", ":")))
    return {"checked": "local-process-table", "active": 0}


def listening_ports():
    if sys.platform == "win32":
        result = subprocess.run(["powershell.exe","-NoProfile","-NonInteractive","-Command",
            "Get-NetTCPConnection -State Listen | Select-Object -ExpandProperty LocalPort"],
            capture_output=True,check=True,timeout=60)
        return {int(line) for line in result.stdout.decode().splitlines() if line.strip()}
    result=set()
    for name in ("tcp","tcp6"):
        path=Path("/proc/net")/name
        if name=="tcp6" and not path.exists():
            continue
        for row in path.read_text().splitlines()[1:]:
            columns=row.split()
            if columns[3]=="0A":
                result.add(int(columns[1].rsplit(":",1)[1],16))
    return result


def stop_services(names):
    """Request graceful stop from an explicitly named OS service manager.
    Never signal arbitrary or recycled PIDs from the database.
    """
    for name in names:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.@-]{0,127}",name):
            raise ValueError("invalid explicit legacy service name")
        if sys.platform.startswith("linux"):
            if not name.endswith(".service"):
                raise ValueError("specify an explicit systemd .service unit")
            subprocess.run(["systemctl","stop",name],check=True,timeout=120)
            state=subprocess.run(["systemctl","show",name,"--property=ActiveState,MainPID,ControlPID"],
                                 check=True,capture_output=True,timeout=30).stdout.decode()
            if not {"ActiveState=inactive","MainPID=0","ControlPID=0"} <= set(state.splitlines()):
                raise ValueError("legacy systemd service did not stop")
        elif sys.platform=="win32":
            script="Stop-Service -Name '"+name+"' -ErrorAction Stop; (Get-Service -Name '"+name+"').WaitForStatus('Stopped',[TimeSpan]::FromSeconds(90)); (Get-Service -Name '"+name+"').Status"
            result=subprocess.run(["powershell.exe","-NoProfile","-NonInteractive","-Command",script],
                                  check=True,capture_output=True,timeout=120)
            if result.stdout.decode().strip()!="Stopped":
                raise ValueError("legacy Windows service did not stop")
        else:
            raise ValueError("unsupported legacy service manager")


def preflight(database):
    database = Path(database).absolute()
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as c:
        if c.execute("SELECT 1 FROM managed_process_owners WHERE state NOT IN ('STOPPED','FAILED')").fetchone():
            raise ValueError("source has nonterminal managed process records")
        if c.execute("SELECT 1 FROM managed_port_leases WHERE status!='released'").fetchone():
            raise ValueError("source has nonterminal host port leases")
        return verify_quiescent(database, (json.loads(row[0]) for row in c.execute("SELECT state_json FROM managed_sprints")))
