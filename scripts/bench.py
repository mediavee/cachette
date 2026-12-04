#!/usr/bin/env python3
"""Reproducible local performance & RSS benchmark for Cachette v2.

Measures:
  1. Release binary size and CLI cold start (`cachette --version`, `cachette status`).
  2. Local execution overhead (`cachette exec -- true` warm daemon).
  3. HTTP store throughput & p50/p95 latency (GET / PUT at 4 KiB, 64 KiB, 1 MiB, 32 MiB)
     over loopback HTTP/1.1 keep-alive, plus live peak RSS sampling during 64x32 MiB GETs.
"""

import concurrent.futures
import http.client
import os
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time


def sample_rss_mib(pid: int) -> float:
    try:
        out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True).strip()
        return int(out) / 1024.0 if out else 0.0
    except Exception:
        return 0.0


def measure_cmd(cmd: list[str], runs: int = 15, env: dict | None = None) -> tuple[float, float]:
    times = []
    for _ in range(3):
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env, check=True)
    for _ in range(runs):
        t0 = time.perf_counter()
        subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env, check=True)
        times.append((time.perf_counter() - t0) * 1000.0)
    times.sort()
    return statistics.median(times), times[int(len(times) * 0.95)]


def stop_daemon(state_dir: str) -> None:
    """Stops the daemon that `cachette exec` started on demand in `state_dir`.

    The daemon detaches from its client by design, so nothing else ends it: left alone it would
    outlive the benchmark as an orphan `__daemon` holding a deleted state directory.
    """
    pid = None
    try:
        with open(os.path.join(state_dir, "daemon.pid")) as f:
            pid = int(f.read().strip())
    except (OSError, ValueError):
        pass
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(5)
            s.connect(os.path.join(state_dir, "daemon.sock"))
            s.sendall(b'{"type":"shutdown"}\n')
            s.recv(256)
    except OSError:
        pass
    if pid is None:
        return
    deadline = time.time() + 5
    while time.time() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.05)
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass


def http_bench(host: str, port: int, path: str, method: str, payload: bytes,
               token: str, concurrency: int, total_reqs: int, server_pid: int) -> dict:
    headers = {"Authorization": f"Bearer {token}"}
    latencies = []
    errors = 0
    stop_sample = threading.Event()
    peak_rss = [sample_rss_mib(server_pid)]

    def sampler():
        while not stop_sample.is_set():
            r = sample_rss_mib(server_pid)
            if r > peak_rss[0]:
                peak_rss[0] = r
            time.sleep(0.05)

    t_s = threading.Thread(target=sampler, daemon=True)
    t_s.start()

    per_worker = max(1, total_reqs // concurrency)

    def worker(wid: int):
        nonlocal errors
        conn = http.client.HTTPConnection(host, port, timeout=30)
        local_lats = []
        local_errs = 0
        for i in range(per_worker):
            p = path if method == "GET" else f"{path}-{wid}-{i}"
            t0 = time.perf_counter()
            try:
                if method == "GET":
                    conn.request("GET", p, headers=headers)
                else:
                    conn.request("PUT", p, body=payload, headers=headers)
                resp = conn.getresponse()
                # Drain full body in 64 KiB chunks so memory stays flat in bench client too.
                while resp.read(65536):
                    pass
                if resp.status not in (200, 201, 204):
                    local_errs += 1
            except Exception:
                local_errs += 1
                conn.close()
                conn = http.client.HTTPConnection(host, port, timeout=30)
            local_lats.append((time.perf_counter() - t0) * 1000.0)
        conn.close()
        return local_lats, local_errs

    t_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        futs = [pool.submit(worker, i) for i in range(concurrency)]
        for f in futs:
            ls, es = f.result()
            latencies.extend(ls)
            errors += es
    elapsed = time.perf_counter() - t_start
    stop_sample.set()
    t_s.join()

    latencies.sort()
    done = len(latencies)
    rps = done / max(elapsed, 1e-6)
    mb_s = (done * len(payload) / (1024 * 1024)) / max(elapsed, 1e-6)
    return {
        "reqs": done,
        "errors": errors,
        "rps": rps,
        "mib_s": mb_s,
        "p50_ms": statistics.median(latencies) if latencies else 0.0,
        "p95_ms": latencies[int(len(latencies) * 0.95)] if latencies else 0.0,
        "peak_rss_mib": peak_rss[0],
    }


def main():
    bin_path = sys.argv[1] if len(sys.argv) > 1 else "target/release/cachette"
    bin_path = os.path.abspath(bin_path)
    bin_mib = os.path.getsize(bin_path) / (1024 * 1024)
    print(f"Binary: {bin_path} ({bin_mib:.2f} MiB)")

    work = tempfile.mkdtemp(prefix="cachette-bench-", dir="/tmp")
    server = None
    state_dir = os.path.join(work, "state")
    try:
        os.makedirs(state_dir, exist_ok=True)
        env = os.environ.copy()
        env["CACHETTE_STATE_DIR"] = state_dir

        v_med, v_p95 = measure_cmd([bin_path, "--version"], env=env)
        s_med, s_p95 = measure_cmd([bin_path, "status"], env=env)
        e_med, e_p95 = measure_cmd([bin_path, "exec", "--", "/usr/bin/true"], env=env)
        print(f"CLI --version : median {v_med:.2f} ms (p95 {v_p95:.2f} ms)")
        print(f"CLI status    : median {s_med:.2f} ms (p95 {s_p95:.2f} ms)")
        print(f"CLI exec true : median {e_med:.2f} ms (p95 {e_p95:.2f} ms)")

        tokens = os.path.join(work, "tokens.toml")
        with open(tokens, "w") as f:
            f.write(
                '[[tokens]]\nname="bench"\ntenant="bench"\nauthor="bench"\nrole="blessed"\nsecret="bench-secret"\n'
            )
        data_dir = os.path.join(work, "data")
        os.makedirs(data_dir, exist_ok=True)
        out_path = os.path.join(work, "srv.out")
        err_path = os.path.join(work, "srv.err")
        out_f = open(out_path, "w")
        err_f = open(err_path, "w")
        server = subprocess.Popen(
            [
                bin_path, "serve",
                "--listen", "127.0.0.1:0",
                "--data-dir", data_dir,
                "--tokens", tokens,
                "--blessed-max-size", "2GiB",
                "--swarm-max-size", "1GiB",
                "--min-free-disk", "1MiB",
                "--durability", "fast",
            ],
            stdout=out_f,
            stderr=err_f,
        )
        addr = ""
        for _ in range(100):
            with open(out_path) as rf:
                for line in rf:
                    if line.startswith("listening "):
                        addr = line.strip().split(" ", 1)[1]
                        break
            if addr:
                break
            time.sleep(0.05)
        if not addr:
            raise RuntimeError("server failed to start")
        host_port = addr.split("://", 1)[1]
        host, port_s = host_port.rsplit(":", 1)
        port = int(port_s)
        print(f"Server listening on {addr} (idle RSS: {sample_rss_mib(server.pid):.1f} MiB)")

        # Seed objects for GET tests
        sizes = [
            ("4 KiB", 4 * 1024, 16, 1600, 16, 400),
            ("64 KiB", 64 * 1024, 16, 1200, 16, 320),
            ("1 MiB", 1024 * 1024, 16, 400, 16, 128),
            ("32 MiB", 32 * 1024 * 1024, 64, 64, 16, 16),
        ]
        print("\n| Operation | Size | Conc | Reqs | RPS | MiB/s | p50 ms | p95 ms | Peak RSS (MiB) | Errors |")
        print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for label, sz, g_c, g_n, p_c, p_n in sizes:
            payload = os.urandom(min(sz, 1024 * 1024))
            if len(payload) < sz:
                payload = payload * (sz // len(payload))
            key_path = f"/gradle/seed-{sz}"
            conn = http.client.HTTPConnection(host, port, timeout=30)
            conn.request("PUT", key_path, body=payload, headers={"Authorization": "Bearer bench-secret"})
            r = conn.getresponse()
            r.read()
            assert r.status in (200, 201), f"seed failed {r.status}"
            conn.close()

            g = http_bench(host, port, key_path, "GET", payload, "bench-secret", g_c, g_n, server.pid)
            print(f"| GET | {label} | {g_c} | {g['reqs']} | {g['rps']:.0f} | {g['mib_s']:.0f} | {g['p50_ms']:.2f} | {g['p95_ms']:.2f} | {g['peak_rss_mib']:.1f} | {g['errors']} |")
            p = http_bench(host, port, f"/gradle/put-{sz}", "PUT", payload, "bench-secret", p_c, p_n, server.pid)
            print(f"| PUT (fast) | {label} | {p_c} | {p['reqs']} | {p['rps']:.0f} | {p['mib_s']:.0f} | {p['p50_ms']:.2f} | {p['p95_ms']:.2f} | {p['peak_rss_mib']:.1f} | {p['errors']} |")
        # Also measure PUT with --durability durable (fsync + SQLite synchronous=FULL) honestly.
        server.terminate()
        server.wait(timeout=10)
        server = None
        durable_dir = os.path.join(work, "data-durable")
        os.makedirs(durable_dir, exist_ok=True)
        out_path2 = os.path.join(work, "srv-durable.out")
        err_path2 = os.path.join(work, "srv-durable.err")
        out_f2 = open(out_path2, "w")
        err_f2 = open(err_path2, "w")
        server = subprocess.Popen(
            [
                bin_path, "serve",
                "--listen", "127.0.0.1:0",
                "--data-dir", durable_dir,
                "--tokens", tokens,
                "--blessed-max-size", "2GiB",
                "--swarm-max-size", "1GiB",
                "--min-free-disk", "1MiB",
                "--durability", "durable",
            ],
            stdout=out_f2,
            stderr=err_f2,
        )
        addr2 = ""
        for _ in range(100):
            with open(out_path2) as rf:
                for line in rf:
                    if line.startswith("listening "):
                        addr2 = line.strip().split(" ", 1)[1]
                        break
            if addr2:
                break
            time.sleep(0.05)
        if not addr2:
            raise RuntimeError("durable server failed to start")
        host2, port_s2 = addr2.split("://", 1)[1].rsplit(":", 1)
        port2 = int(port_s2)
        for label, sz, p_c, p_n in [
            ("4 KiB", 4 * 1024, 16, 160),
            ("1 MiB", 1024 * 1024, 16, 64),
        ]:
            payload = os.urandom(min(sz, 1024 * 1024))
            d = http_bench(host2, port2, f"/gradle/dur-{sz}", "PUT", payload, "bench-secret", p_c, p_n, server.pid)
            print(f"| PUT (durable) | {label} | {p_c} | {d['reqs']} | {d['rps']:.0f} | {d['mib_s']:.0f} | {d['p50_ms']:.2f} | {d['p95_ms']:.2f} | {d['peak_rss_mib']:.1f} | {d['errors']} |")
    finally:
        stop_daemon(state_dir)
        if server is not None:
            server.terminate()
            try:
                server.wait(timeout=10)
            except Exception:
                server.kill()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
