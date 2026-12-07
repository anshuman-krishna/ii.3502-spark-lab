"""
summarise spark event logs (logs/spark-events/*), the files the history server reads. plain python.
    python3 eventlog_summary.py        # every run
    python3 eventlog_summary.py E4     # only runs whose app name contains "e4"
per run: duration, jobs, stages (+ re-attempts), tasks, failed tasks by reason, executors removed.
spark 4 writes each log as a folder of zstd files, decompressed with the `zstd` command.
"""
import glob
import json
import os
import subprocess
import sys

LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs", "spark-events")


def events(folder):
    """yield every json event of one run (decompressing .zstd files)."""
    for f in sorted(glob.glob(os.path.join(folder, "events_*"))):
        data = subprocess.run(["zstd", "-dc", f], capture_output=True).stdout if f.endswith(".zstd") \
            else open(f, "rb").read()
        for line in data.decode().splitlines():
            yield json.loads(line)


def summarise(folder):
    """count jobs, stages, re-attempts, tasks, failure reasons and executor changes for one run."""
    s = {"name": "?", "start": 0, "end": 0, "jobs": 0, "stages": 0, "reattempts": 0, "tasks": 0,
         "failed": {}, "exec_added": 0, "exec_removed": [], "first_stage_task_s": 0.0}
    first_stage = None
    for e in events(folder):
        ev = e["Event"]
        if ev == "SparkListenerApplicationStart":
            s["name"], s["start"] = e["App Name"], e["Timestamp"]
        elif ev == "SparkListenerApplicationEnd":
            s["end"] = e["Timestamp"]
        elif ev == "SparkListenerJobStart":
            s["jobs"] += 1
        elif ev == "SparkListenerStageCompleted":
            s["stages"] += 1
            s["reattempts"] += e["Stage Info"]["Stage Attempt ID"] > 0
            if first_stage is None:
                first_stage = e["Stage Info"]["Stage ID"]
        elif ev == "SparkListenerTaskEnd":
            s["tasks"] += 1
            reason = e["Task End Reason"]["Reason"]
            if reason != "Success":
                s["failed"][reason] = s["failed"].get(reason, 0) + 1
            if e["Stage ID"] == (first_stage if first_stage is not None else 0):
                s["first_stage_task_s"] += (e.get("Task Metrics") or {}).get("Executor Run Time", 0) / 1000
        elif ev == "SparkListenerExecutorAdded":
            s["exec_added"] += 1
        elif ev == "SparkListenerExecutorRemoved":
            s["exec_removed"].append(f'{e["Executor ID"]}: {e["Removed Reason"][:70]}')
    return s


def main():
    """print one summary block per run (optionally filtered by app name)."""
    wanted = sys.argv[1].lower() if len(sys.argv) > 1 else ""
    for folder in sorted(glob.glob(os.path.join(LOG_DIR, "*"))):
        s = summarise(folder)
        if wanted not in s["name"].lower():
            continue
        dur = (s["end"] - s["start"]) / 1000 if s["end"] else float("nan")
        print(f"{s['name']}\n   {os.path.basename(folder)}  duration {dur:.1f} s  jobs {s['jobs']}  "
              f"stages {s['stages']} (re-attempts {s['reattempts']})  task attempts {s['tasks']}")
        print(f"   build stage task time {s['first_stage_task_s']:.1f} s   executors added "
              f"{s['exec_added']}   failed tasks {s['failed'] or 'none'}")
        for r in s["exec_removed"]:
            print(f"   executor removed -> {r}")


if __name__ == "__main__":
    main()
