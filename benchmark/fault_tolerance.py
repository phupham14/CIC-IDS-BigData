"""
B6 - Chịu lỗi (fault tolerance) - chạy trên HOST (cần Docker CLI), cluster phải đang chạy đủ.

    python benchmark/fault_tolerance.py [--scenarios worker,datanode] [--runs 3]

Mỗi kịch bản:
  1. baseline : chạy job bình thường (1 warm-up + runs lần)
  2. failure  : chạy lại job, --kill-delay giây sau khi job xong vòng 1/3 (tức giữa vòng 2,
                lúc task đang chạy) thì `docker kill` container mục tiêu
                (tắt restart tự động trước để container không tự sống lại giữa chừng)
  3. so sánh  : thời gian chạy + kết quả (rows, checksum) phải giống hệt baseline
                -> status "ok" nếu khớp, "mismatch" nếu khác, "failed" nếu job lỗi
  4. khôi phục: bật lại container, chờ cluster đủ 2 worker / 2 DataNode rồi mới đo lần tiếp theo

Kết quả: results/b6_fault_tolerance.csv (seconds = thời gian job, không tính khởi động spark-submit),
log đầy đủ của spark-submit: results/fault_tolerance.log
"""
import argparse
import json
import os
import subprocess
import threading
import time

from common import RESULTS_DIR, now, row, save, parse_list

SCENARIOS = {
    # Spark worker chết -> executor + shuffle output trên đó mất -> chạy lại task/stage.
    # Không cần chỉnh timeout: container chết làm đứt kết nối RPC -> driver biết executor mất ngay.
    "worker": {"script": "fault_tolerance_worker.py", "target": "spark-worker-2", "conf": []},
    # DataNode chết -> HDFS client đọc bản sao còn lại (dfs.replication = 2)
    "datanode": {"script": "fault_tolerance_datanode.py", "target": "datanode2", "conf": []},
}
KILL_TRIGGER = "iteration 1/3"

parser = argparse.ArgumentParser()
parser.add_argument("--scenarios", type=parse_list, default=list(SCENARIOS))
parser.add_argument("--runs", type=int, default=3)
parser.add_argument("--kill-delay", type=float, default=5)
args = parser.parse_args()

LOG = open(os.path.join(RESULTS_DIR, "fault_tolerance.log"), "a", encoding="utf-8")

if os.name == "nt":
    # Không cho Windows ngủ khi đang đo (máy ngủ giữa job làm số đo sai); hết tác dụng khi script thoát
    import ctypes
    ES_CONTINUOUS, ES_SYSTEM_REQUIRED = 0x80000000, 0x00000001
    ctypes.windll.kernel32.SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)


def docker(*cmd, check=True):
    return subprocess.run(["docker", *cmd], capture_output=True, text=True, check=check).stdout.strip()


def cluster_ready():
    # NameNode chỉ coi DataNode là chết sau ~10 phút -> phải kiểm tra cả trạng thái container
    state = {c: docker("inspect", "-f", "{{.State.Running}} {{if .State.Health}}{{.State.Health.Status}}{{end}}",
                       c, check=False)
             for c in ("spark-worker-1", "spark-worker-2", "datanode", "datanode2")}
    if any(not s.startswith("true") for s in state.values()) or \
            any(state[d] != "true healthy" for d in ("datanode", "datanode2")):
        return False
    workers = docker("exec", "jupyter", "python3", "-c",
                     "import json,urllib.request as u;"
                     "print(json.load(u.urlopen('http://spark-master:8080/json/'))['aliveworkers'])", check=False)
    report = docker("exec", "namenode", "hdfs", "dfsadmin", "-report", "-live", check=False)
    return workers == "2" and "Live datanodes (2)" in report


def wait_ready(timeout=300):
    start = time.time()
    while not cluster_ready():
        if time.time() - start > timeout:
            raise SystemExit("Cluster không trở lại đủ 2 worker + 2 DataNode")
        time.sleep(3)
    return round(time.time() - start, 1)


def run_job(scenario, kill=False):
    """Chạy job; kill=True -> kill container mục tiêu khi job in KILL_TRIGGER."""
    sc = SCENARIOS[scenario]
    cmd = ["docker", "exec", "jupyter", "spark-submit", *sc["conf"], f"/opt/project/benchmark/{sc['script']}"]
    LOG.write(f"\n===== {now()} {scenario} kill={kill}\n")
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=LOG, text=True, encoding="utf-8")
    result, killer, start = None, None, time.time()
    policy = docker("inspect", "-f", "{{.HostConfig.RestartPolicy.Name}}", sc["target"])

    def kill_target():
        docker("update", "--restart=no", sc["target"])      # không cho tự sống lại giữa chừng
        docker("kill", sc["target"])
        print(f"    -> killed {sc['target']} at {time.time() - start:.1f}s after submit")

    for line in proc.stdout:
        LOG.write(line)
        if kill and killer is None and KILL_TRIGGER in line:
            killer = threading.Timer(args.kill_delay, kill_target)
            killer.start()
        if line.startswith("RESULT "):
            result = json.loads(line[len("RESULT "):])
    proc.wait()
    if killer is not None:
        killer.join()
        docker("update", f"--restart={policy}", sc["target"])
        docker("start", sc["target"])
    LOG.flush()
    return result if proc.returncode == 0 else None


rows = []
for scenario in args.scenarios:
    target = SCENARIOS[scenario]["target"]
    print(f"\n==> {scenario}: kill {target}")
    print(f"    cluster ready ({wait_ready()}s)")
    baseline = None
    for kill, config in ((False, "baseline"), (True, f"kill_{target}")):
        for run in range(0 if not kill else 1, args.runs + 1):     # warm-up chỉ cho baseline
            started = now()
            result = run_job(scenario, kill=kill)
            if result is None:
                status, seconds, n = "failed", None, None
            else:
                seconds, n = result["seconds"], result["rows"]
                if not kill and baseline is None:
                    baseline = (result["rows"], result["checksum"])
                status = "ok" if (result["rows"], result["checksum"]) == baseline else "mismatch"
            rows.append(row(benchmark="fault_tolerance", engine="spark", task=scenario, table="flows",
                            data_pct=100, config=config, run=run, seconds=seconds, rows=n,
                            status=status, started_at=started))
            recovery = wait_ready() if kill else 0
            print(f"    {config:<22} run {run}: {seconds}s rows={n} {status}"
                  + (f" (cluster recovered {recovery}s after restart)" if kill else ""))

save("b6_fault_tolerance", rows)
