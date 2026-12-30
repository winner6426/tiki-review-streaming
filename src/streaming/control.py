"""Start/status/stop the pipeline inside spark-master without shell-wide pkill."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import time


def pipelines():
    found = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            argv = (entry / "cmdline").read_bytes().decode(errors="replace").split("\0")
        except (OSError, ProcessLookupError):
            continue
        if (argv and os.path.basename(argv[0]) == "java"
                and "org.apache.spark.deploy.SparkSubmit" in argv
                and any(a.endswith("src/streaming/main.py") for a in argv)):
            found.append({"pid": int(entry.name), "argv": [a for a in argv if a]})
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["start", "status", "stop"])
    parser.add_argument("--mode", choices=["compact", "standalone"], default="standalone")
    args = parser.parse_args()
    active = pipelines()
    if args.action == "status":
        print(json.dumps(active, indent=2))
    elif args.action == "stop":
        for process in active:
            os.kill(process["pid"], signal.SIGTERM)
        deadline = time.monotonic() + 60
        while pipelines() and time.monotonic() < deadline:
            time.sleep(0.5)
        if pipelines():
            raise SystemExit("Pipeline is still stopping; do not start another instance yet")
        print("Pipeline stopped; data and checkpoints retained")
    elif active:
        print("Pipeline is already running; stop it before switching profiles")
        print(json.dumps(active, indent=2))
    else:
        env = os.environ.copy()
        env.setdefault("PIPELINE_PROGRESS_DIR", f"/data/lake/_metrics/{args.mode}")
        command = ["/opt/spark/bin/spark-submit"]
        if args.mode == "compact":
            command += ["--master", "local[2]", "--driver-memory", "768m"]
            env["SOURCE_PARTITIONS"] = "1"
            env["BATCH_SHUFFLE_PARTITIONS"] = "1"
        command += ["src/streaming/main.py"]
        with open("/tmp/tiki-pipeline.log", "w", encoding="utf-8") as output:
            proc = subprocess.Popen(command, cwd="/opt/app", env=env,
                                    stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
        print(f"Started {args.mode} pipeline, PID {proc.pid}; log: /tmp/tiki-pipeline.log")


if __name__ == "__main__":
    main()
