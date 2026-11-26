"""Publish only this homework using the user's existing Git credential manager."""
import json
import os
from pathlib import Path
import subprocess
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def main():
    os.environ["GIT_TERMINAL_PROMPT"] = "0"
    credential = subprocess.run(["git", "credential", "fill"], input="protocol=https\nhost=github.com\n\n",
                                text=True, capture_output=True)
    fields = dict(line.split("=", 1) for line in credential.stdout.splitlines() if "=" in line)
    token = os.environ.get("GH_TOKEN") or fields.get("password")
    if not token:
        raise SystemExit("GitHub authentication required; no stored Git credential or GH_TOKEN found.")

    def api(path, payload=None):
        request = urllib.request.Request("https://api.github.com" + path,
            data=json.dumps(payload).encode() if payload is not None else None,
            headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json",
                     "Content-Type": "application/json", "User-Agent": "de-hw5"})
        with urllib.request.urlopen(request) as response:
            return json.load(response)

    user = api("/user")["login"]
    if "--check" in os.sys.argv:
        print("Authenticated GitHub user:", user)
        return
    subprocess.run([os.sys.executable, str(ROOT / "scripts/verify_evidence.py")], cwd=ROOT, check=True)
    repo = api("/user/repos", {"name": "kubernetes-skill-pairs", "private": False,
        "description": "Data Engineering HW5: Kubernetes Jobs, RustFS S3, OOM, scheduling, preemption and quotas (Java vacancies)"})
    subprocess.run(["git", "init", "-b", "main"], cwd=ROOT, check=True)
    subprocess.run(["git", "add", ".gitignore", ".dockerignore", "Dockerfile", "README.md", "requirements.txt",
                    "src", "scripts", "k8s", "baseline", "logs", "results", "tests"], cwd=ROOT, check=True)
    subprocess.run(["git", "commit", "-m", "Implement HW5 Kubernetes skill-pair pipeline and record local experiments"], cwd=ROOT, check=True)
    subprocess.run(["git", "remote", "add", "origin", repo["clone_url"]], cwd=ROOT, check=True)
    subprocess.run(["git", "push", "-u", "origin", "main"], cwd=ROOT, check=True)
    print("Published:", repo["html_url"])


if __name__ == "__main__":
    main()
