#!/usr/bin/env python3
"""
V4 Observability Follow-up Validator
Polls /api/system/status and /api/paper/status for 120+ seconds,
then prints all required metrics.
No changes to strategy, thresholds, or logic.
"""

import subprocess
import sys
import time
import json
import urllib.request
import urllib.error
import os
import signal

STATUS_URL  = "http://127.0.0.1:8000/api/system/status"
PAPER_URL   = "http://127.0.0.1:8000/api/paper/status"
SIGNAL_URL  = "http://127.0.0.1:8000/api/signal/status"
WARM_SECS   = 30      # wait for bootstrap + WS to stabilise
RUN_SECS    = 130     # polling duration (>= 120 s requirement)
POLL_EVERY  = 5       # seconds between polls

GREEN = "\033[92m"
RED   = "\033[91m"
CYAN  = "\033[96m"
RESET = "\033[0m"

def fetch(url: str) -> dict:
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return json.loads(r.read())
    except Exception as e:
        return {"__error__": str(e)}

def start_server() -> subprocess.Popen:
    env = os.environ.copy()
    env["TRADING_MODE"] = "PAPER"
    proc = subprocess.Popen(
        [sys.executable, "v1_backend_final.py"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        cwd=os.path.dirname(os.path.abspath(__file__)) or ".",
    )
    return proc

def wait_ready(timeout=60) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(STATUS_URL, timeout=2):
                return True
        except Exception:
            time.sleep(1)
    return False


def main():
    print(f"\n{CYAN}=== V4 Observability Follow-up ==={RESET}")
    print("Starting backend (PAPER mode) …")

    proc = start_server()
    try:
        if not wait_ready(60):
            print(f"{RED}Backend did not become ready in 60s — aborting.{RESET}")
            proc.terminate()
            sys.exit(1)

        print(f"Backend ready. Warming up for {WARM_SECS}s …")
        time.sleep(WARM_SECS)

        print(f"Polling for {RUN_SECS}s (every {POLL_EVERY}s) …\n")
        start = time.time()
        snapshots = []
        while (elapsed := time.time() - start) < RUN_SECS:
            sys_snap  = fetch(STATUS_URL)
            paper_snap = fetch(PAPER_URL)
            snapshots.append({
                "t": round(elapsed, 1),
                "sys": sys_snap,
                "paper": paper_snap,
            })
            # Brief progress line
            sr = sys_snap.get("scanner_run_count", "?")
            sa = sys_snap.get("scanner_avg_runtime_ms", "?")
            sg = sys_snap.get("signal_run_count", "?")
            pr = paper_snap.get("paper_run_count", "?")
            tm = sys_snap.get("total_messages", "?")
            print(f"  t={elapsed:5.1f}s  scanner_runs={sr}  scanner_avg={sa}ms"
                  f"  signal_runs={sg}  paper_runs={pr}  ws_msgs={tm}")
            time.sleep(POLL_EVERY)

        # ── Final snapshot ──
        final_sys   = snapshots[-1]["sys"]
        final_paper = snapshots[-1]["paper"]
        actual_secs = round(time.time() - start, 1)

        print(f"\n{CYAN}=== RESULTS  (runtime: {actual_secs}s) ==={RESET}\n")

        # ── Scanner ──
        sc_runs = final_sys.get("scanner_run_count", 0)
        sc_avg  = final_sys.get("scanner_avg_runtime_ms", 0.0)
        sc_p95  = final_sys.get("scanner_p95_runtime_ms", 0.0)

        # ── Signal ──
        sig_runs = final_sys.get("signal_run_count", 0)
        sig_avg  = final_sys.get("signal_avg_runtime_ms", 0.0)
        sig_p95  = final_sys.get("signal_p95_runtime_ms", 0.0)

        # ── Paper ──
        p_runs = final_paper.get("paper_run_count", 0)
        p_avg  = final_paper.get("paper_avg_runtime_ms", 0.0)
        p_p95  = final_paper.get("paper_p95_runtime_ms", 0.0)

        # ── WS stream ──
        ticker_cnt    = final_sys.get("ticker_count", 0)
        trade_cnt     = final_sys.get("trade_count", 0)
        ob_cnt        = final_sys.get("orderbook_count", 0)
        errors        = final_sys.get("error_count", 0)
        malformed     = final_sys.get("malformed_count", 0)
        reconnects    = final_sys.get("reconnect_count", 0)

        ok = lambda x: f"{GREEN}✓{RESET} {x}"
        fail = lambda x: f"{RED}✗ FAIL {x}{RESET}"

        print(f"  scanner_run_count      : {sc_runs}")
        print(f"  scanner_avg_runtime_ms : {sc_avg:.3f} ms")
        print(f"  scanner_p95_runtime_ms : {sc_p95:.3f} ms")
        print()
        print(f"  signal_run_count       : {sig_runs}")
        print(f"  signal_avg_runtime_ms  : {sig_avg:.3f} ms")
        print(f"  signal_p95_runtime_ms  : {sig_p95:.3f} ms")
        print()
        print(f"  paper_run_count        : {p_runs}")
        print(f"  paper_avg_runtime_ms   : {p_avg:.3f} ms")
        print(f"  paper_p95_runtime_ms   : {p_p95:.3f} ms")
        print()
        print(f"  ticker_messages  > 0   : {ok(ticker_cnt) if ticker_cnt > 0 else fail(ticker_cnt)}")
        print(f"  trade_messages   > 0   : {ok(trade_cnt) if trade_cnt > 0 else fail(trade_cnt)}")
        print(f"  orderbook_msgs   > 0   : {ok(ob_cnt) if ob_cnt > 0 else fail(ob_cnt)}")
        print()
        print(f"  errors                 : {errors}")
        print(f"  malformed              : {malformed}")
        print(f"  reconnects             : {reconnects}")

        # ── Additional from signal distribution ──
        buy_c  = final_sys.get("buy_count", "?")
        hold_c = final_sys.get("hold_count", "?")
        sell_c = final_sys.get("sell_count", "?")
        print(f"\n  signal distribution    : BUY={buy_c}  HOLD={hold_c}  SELL={sell_c}")

        # ── Dump final JSON for record ──
        out_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "v4_obs_result.json")
        with open(out_path, "w") as f:
            json.dump({"actual_runtime_secs": actual_secs,
                       "final_sys": final_sys,
                       "final_paper": final_paper,
                       "all_snapshots": snapshots}, f, indent=2)
        print(f"\n  Full result saved → {out_path}")

        # ── Verdict ──
        passes = ticker_cnt > 0 and trade_cnt > 0 and ob_cnt > 0 and errors == 0 and malformed == 0
        print(f"\n  Observability check: {ok('PASS') if passes else fail('FAIL')}")

    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        print("  Backend stopped.\n")


if __name__ == "__main__":
    main()

