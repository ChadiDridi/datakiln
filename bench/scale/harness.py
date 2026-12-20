"""Run one benchmark command and record wall time, peak memory and peak temp-file size.

    python harness.py <label> <results.jsonl> <temp dir> -- <command...>

Stops the command if its temp files pass MAX_TMP_GB (default 30) or either disk (the temp
dir's, or /) drops below 8 GB free, so a runaway spill cannot fill the machine. Peak memory comes from /usr/bin/time -v.
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

label, results, tmp = sys.argv[1:4]
cmd = sys.argv[sys.argv.index("--") + 1 :]
MIN_FREE = 8 << 30
MAX_TMP = int(os.environ.get("MAX_TMP_GB", "30")) << 30
os.makedirs(tmp, exist_ok=True)


def dir_size(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.lstat(os.path.join(root, f)).st_size
            except OSError:
                pass
    return total


timing = tempfile.NamedTemporaryFile(delete=False, suffix=".time")
out = tempfile.NamedTemporaryFile(delete=False, suffix=".out")
start = time.perf_counter()
proc = subprocess.Popen(["/usr/bin/time", "-v", "-o", timing.name, *cmd], stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
peak_tmp, killed = 0, None
while proc.poll() is None:
    peak_tmp = max(peak_tmp, dir_size(tmp))
    if peak_tmp > MAX_TMP and not killed:
        killed = f"stopped: temp files passed {MAX_TMP >> 30} GB"
        os.killpg(proc.pid, signal.SIGKILL)
    for disk in (tmp, "/"):
        free = shutil.disk_usage(disk).free
        if free < MIN_FREE and not killed:
            killed = f"stopped: only {free >> 20} MB free on {disk}"
            os.killpg(proc.pid, signal.SIGKILL)
    time.sleep(1)
wall = time.perf_counter() - start
rss = next((int(l.split()[-1]) * 1024 for l in open(timing.name) if "Maximum resident" in l), None)
text = open(out.name, errors="replace").read()
rec = {"label": label, "exit": proc.returncode, "wall_s": round(wall, 2), "peak_rss_mb": rss and rss >> 20,
       "peak_tmp_mb": peak_tmp >> 20, "killed": killed, "output": text[-3000:]}
with open(results, "a") as f:
    f.write(json.dumps(rec) + "\n")
print(f"{label}: exit {proc.returncode}, {wall:.1f}s, rss {rec['peak_rss_mb']} MB, tmp {rec['peak_tmp_mb']} MB {killed or ''}")
print(text[-1500:])
shutil.rmtree(tmp, ignore_errors=True)  # a killed run leaves its spill files behind
os.unlink(timing.name)
os.unlink(out.name)
