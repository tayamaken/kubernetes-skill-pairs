"""Execute and assert real Kubernetes experiments; save raw API objects and logs."""
import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import secrets
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
KUBECONFIG = ROOT / ".runtime/kubeconfig"
IMAGE = "de-hw5-pairs:1"
NS = "de-hw5"
LOG = None


def command(args, check=True, stdin=None):
    result = subprocess.run(args, input=stdin, encoding="utf-8", errors="replace", capture_output=True)
    if LOG:
        with LOG.open("a", encoding="utf-8") as file:
            file.write(f"\n$ {' '.join(map(str, args))}\n{result.stdout}{result.stderr}\nexit={result.returncode}\n")
    if check and result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return result


def k(*args, check=True, stdin=None):
    return command(["kubectl", "--kubeconfig", str(KUBECONFIG), *args], check, stdin)


def get(kind, name=None, ns=NS):
    args = ["get", kind]
    if name:
        args.append(name)
    if ns:
        args += ["-n", ns]
    return json.loads(k(*args, "-o", "json").stdout)


def save(name, obj):
    (ROOT / "logs" / name).write_text(json.dumps(obj, indent=2, ensure_ascii=False), encoding="utf-8")


def apply(name, obj):
    path = ROOT / "k8s" / (name + ".json")
    path.write_text(json.dumps(obj, indent=2), encoding="utf-8")
    return k("apply", "-f", str(path))


def wait_for(predicate, seconds=180):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(2)
    raise TimeoutError("Condition did not become true")


def job(name, mode, limit="256Mi", source=False, s3=False, indexed=False, extra=None):
    container = {"name": "pairs", "image": IMAGE, "imagePullPolicy": "Never", "args": [mode] + (extra or []),
                 "resources": {"requests": {"cpu": "100m", "memory": min_request(limit)},
                               "limits": {"cpu": "1", "memory": limit}}}
    spec = {"restartPolicy": "Never", "automountServiceAccountToken": False, "containers": [container]}
    if source:
        spec["volumes"] = [{"name": "dataset", "hostPath": {"path": "/datasets", "type": "Directory"}},
                           {"name": "json", "hostPath": {"path": "/json-input", "type": "Directory"}}]
        container["volumeMounts"] = [{"name": "dataset", "mountPath": "/datasets", "readOnly": True},
                                     {"name": "json", "mountPath": "/json-input", "readOnly": True}]
    if s3:
        container["envFrom"] = [{"secretRef": {"name": "s3-credentials"}}]
        container["env"] = [{"name": "S3_ENDPOINT", "value": "http://rustfs:9000"},
                            {"name": "AWS_DEFAULT_REGION", "value": "us-east-1"}]
    result = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": NS},
              "spec": {"backoffLimit": 0, "activeDeadlineSeconds": 600, "template": {"spec": spec}}}
    if indexed:
        result["spec"].update({"completionMode": "Indexed", "completions": 4, "parallelism": 4})
    return result


def min_request(limit):
    return "8Mi" if limit == "16Mi" else "32Mi"


def run_job(name, obj, failed=False):
    apply(name, obj)
    status = wait_for(lambda: next((c for c in get("job", name)["status"].get("conditions", [])
                                  if c["type"] in ("Complete", "Failed") and c["status"] == "True"), None), 600)
    pods = json.loads(k("get", "pods", "-n", NS, "-l", "job-name=" + name, "-o", "json").stdout)
    save(name + "-pods.json", pods)
    for pod in pods["items"]:
        pod_name = pod["metadata"]["name"]
        result = k("logs", "-n", NS, pod_name, check=False)
        (ROOT / "logs" / (pod_name + ".log")).write_text(result.stdout + result.stderr, encoding="utf-8")
    save(name + "-job.json", get("job", name))
    if (status["type"] == "Failed") != failed:
        raise RuntimeError(f"Unexpected job result: {name}: {status}")
    return pods


def storage():
    # Credentials are generated locally; neither Secret nor secret values are logged or committed.
    file = ROOT / ".runtime/secret.json"
    if not file.exists():
        secret = {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "s3-credentials", "namespace": NS},
                  "stringData": {"AWS_ACCESS_KEY_ID": "hw5" + secrets.token_hex(6),
                                 "AWS_SECRET_ACCESS_KEY": secrets.token_urlsafe(32)}}
        file.write_text(json.dumps(secret), encoding="utf-8")
    k("apply", "-f", str(file))
    disks = [f"disk{i}" for i in range(1, 7)]
    env = [{"name": "RUSTFS_VOLUMES", "value": "/data/disk{1...6}"},
           {"name": "RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "value": "true"},
           {"name": "RUSTFS_CONSOLE_ENABLE", "value": "false"},
           {"name": "RUSTFS_ADDRESS", "value": "0.0.0.0:9000"},
           {"name": "RUSTFS_OBS_LOG_DIRECTORY", "value": "/tmp/logs"}]
    for name, key in [("RUSTFS_ACCESS_KEY", "AWS_ACCESS_KEY_ID"), ("RUSTFS_SECRET_KEY", "AWS_SECRET_ACCESS_KEY")]:
        env.append({"name": name, "valueFrom": {"secretKeyRef": {"name": "s3-credentials", "key": key}}})
    stateful = {"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": {"name": "rustfs", "namespace": NS},
        "spec": {"serviceName": "rustfs", "replicas": 1, "selector": {"matchLabels": {"app": "rustfs"}},
          "template": {"metadata": {"labels": {"app": "rustfs"}}, "spec": {
            "securityContext": {"runAsUser": 10001, "runAsGroup": 10001, "fsGroup": 10001},
            "automountServiceAccountToken": False, "containers": [{"name": "rustfs", "image": "rustfs/rustfs:1.0.0-rc.5",
                "imagePullPolicy": "IfNotPresent", "env": env, "ports": [{"containerPort": 9000}],
                "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}},
                "readinessProbe": {"tcpSocket": {"port": 9000}, "initialDelaySeconds": 10, "periodSeconds": 5},
                "volumeMounts": [{"name": disk, "mountPath": "/data/" + disk} for disk in disks]}]}},
          "volumeClaimTemplates": [{"metadata": {"name": disk}, "spec": {"accessModes": ["ReadWriteOnce"],
                                    "resources": {"requests": {"storage": "1Gi"}}}} for disk in disks]}}
    apply("rustfs", stateful)
    apply("rustfs-service", {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "rustfs", "namespace": NS},
        "spec": {"type": "NodePort", "selector": {"app": "rustfs"},
                 "ports": [{"port": 9000, "targetPort": 9000, "nodePort": 30900}]}})
    k("rollout", "status", "statefulset/rustfs", "-n", NS, "--timeout=300s")
    save("rustfs-pvc.json", get("pvc"))
    run_job("s3-migrate", job("s3-migrate", "seed", "256Mi", source=True, s3=True, extra=["--json-dir", "/json-input"]))
    run_job("s3-split", job("s3-split", "split", "384Mi", s3=True))
    run_job("pairs-parallel", job("pairs-parallel", "worker", "192Mi", s3=True, indexed=True))
    run_job("pairs-reduce", job("pairs-reduce", "reduce", "192Mi", s3=True))
    # Export through a short-lived pod; no credentials leave the cluster.
    obj = job("export-results", "export", "192Mi", s3=True, extra=["--output", "/tmp/results"])
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "export-results", "namespace": NS},
           "spec": obj["spec"]["template"]["spec"]}
    pod["spec"]["terminationGracePeriodSeconds"] = 1
    pod["spec"]["containers"][0]["command"] = ["sh", "-c", "python src/pipeline.py export --output /tmp/results && sleep 600"]
    del pod["spec"]["containers"][0]["args"]
    apply("export-results", pod)
    k("wait", "-n", NS, "--for=condition=Ready", "pod/export-results", "--timeout=120s")
    wait_for(lambda: k("exec", "-n", NS, "export-results", "--", "test", "-f", "/tmp/results/verification.json", check=False).returncode == 0)
    # A Windows drive colon is parsed as a remote spec by kubectl cp.
    k("cp", NS + "/export-results:/tmp/results/.", "results")
    k("delete", "pod", "export-results", "-n", NS)
    result = k("logs", "rustfs-0", "-n", NS)
    (ROOT / "logs/rustfs.log").write_text(result.stdout, encoding="utf-8")


def memory_experiments():
    pods = run_job("pairs-oom", job("pairs-oom", "local", "16Mi", source=True), failed=True)
    terms = [s["state"].get("terminated", {}) for p in pods["items"] for s in p["status"]["containerStatuses"]]
    assert any(t.get("reason") == "OOMKilled" and t.get("exitCode") == 137 for t in terms), terms
    peaks = []
    for i in range(1, 4):
        name = f"pairs-profile-{i}"
        pods = run_job(name, job(name, "local", "256Mi", source=True))
        content = k("logs", "-n", NS, pods["items"][0]["metadata"]["name"]).stdout
        peaks.append(json.loads(content.splitlines()[0]))
    peak = max(p.get("memory_peak", p["peak_rss_bytes"]) for p in peaks)
    # 25% above measured cgroup peak, rounded up to a 16 MiB step.
    limit = math.ceil(peak * 1.25 / (16 * 1024**2)) * 16
    selection = {"profile_runs": peaks, "measured_peak_bytes": peak, "headroom": 1.25,
                 "rounding_mib": 16, "selected_limit_mib": limit}
    (ROOT / "results/memory-sizing.json").write_text(json.dumps(selection, indent=2), encoding="utf-8")
    run_job("pairs-tuned", job("pairs-tuned", "local", f"{limit}Mi", source=True))


def cpu_milli(value):
    return int(value[:-1]) if value.endswith("m") else round(float(value) * 1000)


def sleeper(name, namespace, cpu, priority=None):
    spec = {"restartPolicy": "Never", "terminationGracePeriodSeconds": 1, "automountServiceAccountToken": False,
        "containers": [{"name": "wait", "image": IMAGE, "imagePullPolicy": "Never", "command": ["sleep", "600"],
          "resources": {"requests": {"cpu": f"{cpu}m", "memory": "16Mi"},
                        "limits": {"cpu": f"{cpu}m", "memory": "32Mi"}}}]}
    if priority:
        spec["priorityClassName"] = priority
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": namespace}, "spec": spec}


def scheduler_experiments():
    for ns in ("hw5-scheduling", "hw5-quota"):
        apply(ns, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}})
    for name, value in [("hw5-low", -10), ("hw5-high", 1000)]:
        apply(name, {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": name},
                     "value": value, "globalDefault": False, "preemptionPolicy": "PreemptLowerPriority"})
    nodes = get("nodes", ns=None)
    node = nodes["items"][0]
    alloc = cpu_milli(node["status"]["allocatable"]["cpu"])
    pods = json.loads(k("get", "pods", "-A", "-o", "json").stdout)
    used = 0
    for pod in pods["items"]:
        if pod["spec"].get("nodeName") == node["metadata"]["name"] and pod["status"]["phase"] not in ("Succeeded", "Failed"):
            regular = sum(cpu_milli(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in pod["spec"]["containers"])
            init = max([cpu_milli(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in pod["spec"].get("initContainers", [])] or [0])
            used += max(regular, init)
    low_request = alloc - used - 100
    assert low_request > 200, (alloc, used)
    save("cpu-capacity.json", {"allocatable_millicpu": alloc, "existing_requests_millicpu": used,
                               "low_request_millicpu": low_request, "free_after_low_millicpu": 100})
    ns = "hw5-scheduling"
    apply("cpu-low", sleeper("cpu-low", ns, low_request, "hw5-low"))
    k("wait", "-n", ns, "--for=condition=Ready", "pod/cpu-low", "--timeout=120s")
    pending = sleeper("cpu-waiting", ns, 200, "hw5-low")
    apply("cpu-waiting", pending)
    wait_for(lambda: any(c.get("reason") == "Unschedulable" and "Insufficient cpu" in c.get("message", "")
                         for c in get("pod", "cpu-waiting", ns)["status"].get("conditions", [])))
    save("cpu-waiting-pod.json", get("pod", "cpu-waiting", ns))
    save("cpu-waiting-events.json", get("events", ns=ns))
    k("delete", "pod", "cpu-waiting", "-n", ns)
    apply("cpu-high", sleeper("cpu-high", ns, 200, "hw5-high"))
    k("wait", "-n", ns, "--for=condition=Ready", "pod/cpu-high", "--timeout=120s")
    events = wait_for(lambda: (lambda e: e if any(x.get("reason") == "Preempted" for x in e["items"]) else None)(get("events", ns=ns)))
    save("preemption-events.json", events)
    save("preemption-pods.json", get("pods", ns=ns))
    k("delete", "pods", "--all", "-n", ns)
    ns = "hw5-quota"
    apply("quota", {"apiVersion": "v1", "kind": "ResourceQuota", "metadata": {"name": "cpu-budget", "namespace": ns},
                     "spec": {"hard": {"requests.cpu": "150m", "limits.cpu": "300m", "requests.memory": "64Mi", "limits.memory": "128Mi", "pods": "2"}}})
    apply("quota-first", sleeper("quota-first", ns, 100))
    k("wait", "-n", ns, "--for=condition=Ready", "pod/quota-first", "--timeout=120s")
    obj = sleeper("quota-second", ns, 100)
    file = ROOT / "k8s/quota-second.json"
    file.write_text(json.dumps(obj, indent=2), encoding="utf-8")
    rejection = k("create", "-f", str(file), check=False)
    assert rejection.returncode and "exceeded quota" in rejection.stderr, rejection
    (ROOT / "logs/quota-rejection.log").write_text(rejection.stderr, encoding="utf-8")
    save("quota-at-rejection.json", get("resourcequota", "cpu-budget", ns))
    k("delete", "pod", "quota-first", "-n", ns, "--wait=true")
    wait_for(lambda: get("resourcequota", "cpu-budget", ns)["status"].get("used", {}).get("requests.cpu") == "0")
    apply("quota-second", obj)
    k("wait", "-n", ns, "--for=condition=Ready", "pod/quota-second", "--timeout=120s")
    save("quota-after-release.json", get("resourcequota", "cpu-budget", ns))
    k("delete", "pod", "quota-second", "-n", ns)


def main():
    global LOG
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["memory", "storage", "scheduling", "all"])
    args = parser.parse_args()
    os.chdir(ROOT)
    LOG = ROOT / "logs" / (args.stage + "-commands.log")
    with LOG.open("a", encoding="utf-8") as file:
        file.write("\nStarted UTC " + datetime.now(timezone.utc).isoformat() + "\n")
    apply("namespace", {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NS}})
    save("cluster-version.json", json.loads(k("version", "-o", "json").stdout))
    save("nodes.json", get("nodes", ns=None))
    if args.stage in ("memory", "all"):
        memory_experiments()
    if args.stage in ("storage", "all"):
        storage()
    if args.stage in ("scheduling", "all"):
        scheduler_experiments()
    save("final-events-" + args.stage + ".json", json.loads(k("get", "events", "-A", "-o", "json").stdout))
    print("Completed:", args.stage)


if __name__ == "__main__":
    main()
