"""Create an isolated kind cluster without changing the user's kubeconfig."""
import argparse
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-dir", type=Path, default=ROOT.parent / "java-vacancy-analysis/data")
    parser.add_argument("--json-dir", type=Path, default=ROOT.parent / "rustfs-data/json_1000")
    args = parser.parse_args()
    runtime = ROOT / ".runtime"
    runtime.mkdir(exist_ok=True)
    config = {"kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4", "nodes": [{
        "role": "control-plane", "extraMounts": [
            {"hostPath": str(args.dataset_dir.resolve()), "containerPath": "/datasets", "readOnly": True},
            {"hostPath": str(args.json_dir.resolve()), "containerPath": "/json-input", "readOnly": True}],
        "extraPortMappings": [{"containerPort": 30900, "hostPort": 19000, "listenAddress": "127.0.0.1"}],
        "kubeadmConfigPatches": ["kind: InitConfiguration\nnodeRegistration:\n  kubeletExtraArgs:\n    system-reserved: cpu=6,memory=256Mi\n"]}]}
    file = runtime / "kind.json"
    file.write_text(json.dumps(config, indent=2), encoding="utf-8")
    kind = os.environ.get("KIND", str(ROOT / ".tools/kind.exe"))
    subprocess.run([kind, "create", "cluster", "--name", "de-hw5", "--image", "kindest/node:v1.35.0",
                    "--config", str(file), "--kubeconfig", str(runtime / "kubeconfig"), "--wait", "180s"], check=True)


if __name__ == "__main__":
    main()
