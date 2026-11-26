"""Validate saved raw evidence before publishing. Does not fabricate run output."""
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read(path):
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def main():
    oom = read("logs/pairs-oom-pods.json")
    assert any(s["state"].get("terminated", {}).get("reason") == "OOMKilled"
               and s["state"]["terminated"]["exitCode"] == 137
               for p in oom["items"] for s in p["status"]["containerStatuses"])
    sizing = read("results/memory-sizing.json")
    assert len(sizing["profile_runs"]) == 3
    limit = sizing["selected_limit_mib"]
    tuned = read("k8s/pairs-tuned.json")
    assert tuned["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"] == f"{limit}Mi"
    tuned_job = read("logs/pairs-tuned-job.json")
    assert any(c["type"] == "Complete" and c["status"] == "True" for c in tuned_job["status"]["conditions"])
    final = read("results/verification.json")
    assert final["all_pairs_match_hw3"] and final["top10_match_hw3"] and final["rows"] == 6907
    assert sum(x["rows"] for x in final["workers"]) == 6907 and len(final["workers"]) == 4
    with (ROOT / "baseline/hw3_skill_pairs.csv").open(encoding="utf-8-sig", newline="") as file:
        expected = list(csv.DictReader(file))
    with (ROOT / "results/skill_pairs.csv").open(encoding="utf-8-sig", newline="") as file:
        actual = list(csv.DictReader(file))
    assert actual == expected
    with (ROOT / "results/top10.csv").open(encoding="utf-8-sig", newline="") as file:
        assert list(csv.DictReader(file)) == expected[:10]
    pending = read("logs/cpu-waiting-pod.json")
    assert pending["status"]["phase"] == "Pending"
    assert any("Insufficient cpu" in c.get("message", "") for c in pending["status"]["conditions"])
    assert any(x.get("reason") == "Preempted" for x in read("logs/preemption-events.json")["items"])
    assert "exceeded quota" in (ROOT / "logs/quota-rejection.log").read_text()
    assert read("logs/quota-after-release.json")["status"]["used"]["requests.cpu"] == "100m"
    pvc = read("logs/rustfs-pvc.json")["items"]
    assert len(pvc) == 6 and all(p["status"]["phase"] == "Bound" for p in pvc)
    migration = read("results/hw2-migration.json")
    assert migration["all_hashes_match"] and migration["objects"] >= 1001
    assert all(x["sha256"] == x["download_sha256"] for x in migration["manifest"])
    # Actual generated secret values must never appear in tracked source/logs.
    secret_path = ROOT / ".runtime/secret.json"
    if secret_path.exists():
        values = read(".runtime/secret.json")["stringData"].values()
        for directory in ("src", "scripts", "k8s", "logs", "results", "baseline"):
            for file in (ROOT / directory).rglob("*"):
                if file.is_file() and "__pycache__" not in file.parts:
                    content = file.read_bytes()
                    assert not any(value.encode() in content for value in values), f"Secret leaked: {file}"
    print("PASS: OOMKilled, measured limit, six PVCs, HW2 migration, 4 workers, all HW3 pairs, CPU wait, preemption, quota, no leaked S3 credentials")


if __name__ == "__main__":
    main()
