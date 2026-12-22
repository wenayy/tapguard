"""Kill the job with SIGKILL several times, restart it from its last checkpoint,
and check that the final alerts are still exactly the reference alerts.
"""

from __future__ import annotations

import argparse
import pathlib
import shutil
import signal
import subprocess
import sys
import time

from verify_flink import verify

ROOT = pathlib.Path(__file__).parents[1]


def latest_checkpoint(folder: pathlib.Path) -> pathlib.Path | None:
    done = [m.parent for m in folder.glob("*/chk-*/_metadata")]
    return max(done, key=lambda p: p.stat().st_mtime, default=None)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/transactions.ndjson")
    ap.add_argument("--kills", type=int, default=3)
    a = ap.parse_args()
    out, chk = ROOT / "data/crash-out", ROOT / "data/crash-checkpoints"
    for d in (out, chk):
        shutil.rmtree(d, ignore_errors=True)
    chk.mkdir(parents=True)

    kills, last = 0, None
    while True:
        cmd = [str(ROOT / "scripts/replay.sh"), "--input", a.input, "--output", str(out), "--parallelism", "2",
               "--checkpoint-dir", f"file://{chk}", "--checkpoint-interval", "500ms", "--merchant-window-s", "3600"]
        if last:
            cmd += ["--restore", f"file://{last}"]
        job = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        while job.poll() is None and kills < a.kills:
            now = latest_checkpoint(chk)
            if now and now != last:       # progress was made since the last restart
                time.sleep(0.7)           # let it work past the checkpoint, so there is something to redo
                if job.poll() is None:
                    job.send_signal(signal.SIGKILL)
                    kills += 1
                    last = latest_checkpoint(chk)
                    print(f"kill {kills}: restarting from {last.name}")
                break
            time.sleep(0.05)
        if job.wait() == 0:
            break
        if job.returncode != -signal.SIGKILL:
            print(f"job failed with exit code {job.returncode}")
            return 1
    problems = verify(a.input, out)
    print("\n".join(problems) if problems else f"identical after {kills} kills")
    return bool(problems) or kills < a.kills


if __name__ == "__main__":
    sys.exit(main())
