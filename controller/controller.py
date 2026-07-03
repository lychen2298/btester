#!/usr/bin/env python3
import argparse
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def run(cmd, **kwargs):
    print("+", " ".join(cmd), flush=True)
    return subprocess.run(cmd, cwd=ROOT, check=True, **kwargs)


def popen(cmd, log_name):
    log_path = ROOT / log_name
    log = log_path.open("w")
    print("+", " ".join(cmd), ">", log_path, flush=True)
    return subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)


def admin_json(path):
    with urllib.request.urlopen(f"http://127.0.0.1:19090{path}", timeout=2) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_health(timeout=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:19090/health", timeout=0.5) as resp:
                if resp.read().decode("utf-8").strip() == "ok":
                    return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("simulator health check timed out")


def e2e(args):
    if args.build:
        run(["go", "build", "./cmd/exchange-simulator", "./cmd/order-agent", "./cmd/marketdata-agent", "./cmd/template-tool"])
        sim_cmd = ["./exchange-simulator"]
        md_cmd = ["./marketdata-agent"]
        order_cmd = ["./order-agent"]
    else:
        sim_cmd = ["go", "run", "./cmd/exchange-simulator"]
        md_cmd = ["go", "run", "./cmd/marketdata-agent"]
        order_cmd = ["go", "run", "./cmd/order-agent"]

    sim = popen(sim_cmd + ["-mode", args.mode], "simulator.log")
    md = None
    try:
        wait_health()
        md = popen(md_cmd + ["-scenario", args.scenario, "-summary", "summary-md.json"], "marketdata-agent.log")
        time.sleep(1)
        run(order_cmd + ["-scenario", args.scenario, "-summary", "summary-order.json"])
        try:
            md.wait(timeout=7)
        except subprocess.TimeoutExpired:
            md.terminate()
            md.wait(timeout=2)
        state = admin_json("/state")
        print(json.dumps({"state": state}, indent=2, ensure_ascii=False))
        for name in ("summary-order.json", "summary-md.json"):
            path = ROOT / name
            if path.exists():
                print(path.name)
                print(path.read_text())
    finally:
        if md and md.poll() is None:
            md.terminate()
        if sim.poll() is None:
            sim.terminate()
            sim.wait(timeout=2)


def main():
    parser = argparse.ArgumentParser(description="btester Python controller")
    sub = parser.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("e2e", help="run local simulator plus agents")
    e.add_argument("--scenario", default="scenarios/local.yaml")
    e.add_argument("--mode", default="stateful-match")
    e.add_argument("--build", action="store_true", help="build binaries first and run them")
    args = parser.parse_args()
    if args.cmd == "e2e":
        e2e(args)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"controller failed: {exc}", file=sys.stderr)
        sys.exit(1)
