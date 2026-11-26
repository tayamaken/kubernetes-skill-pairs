"""Copy original HW2 objects to in-cluster RustFS, verify content hashes."""
import argparse
import hashlib
import json
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[1]


def digest_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, default=ROOT.parent / "rustfs-data")
    args = parser.parse_args()
    creds = json.loads((ROOT / ".runtime/secret.json").read_text())["stringData"]
    s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:19000", region_name="us-east-1",
        aws_access_key_id=creds["AWS_ACCESS_KEY_ID"], aws_secret_access_key=creds["AWS_SECRET_ACCESS_KEY"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
    bucket = "taya-bucket"
    if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=bucket)
    files = [args.source / "it_vacancies_2024.csv"] + sorted((args.source / "json_1000").rglob("*"))
    manifest = []
    for path in files:
        if not path.is_file():
            continue
        key = path.relative_to(args.source).as_posix()
        expected = digest_file(path)
        s3.upload_file(str(path), bucket, key, Config=TransferConfig(max_concurrency=2))
        response = s3.get_object(Bucket=bucket, Key=key)
        actual = hashlib.sha256()
        try:
            for chunk in response["Body"].iter_chunks(chunk_size=1024 * 1024):
                actual.update(chunk)
        finally:
            response["Body"].close()
        if expected != actual.hexdigest():
            raise ValueError("Migration checksum mismatch: " + key)
        manifest.append({"key": key, "bytes": path.stat().st_size, "sha256": expected, "download_sha256": actual.hexdigest()})
        if len(manifest) % 100 == 0 or len(manifest) == 1:
            print("Verified objects:", len(manifest), flush=True)
    result = {"bucket": bucket, "endpoint": "http://127.0.0.1:19000", "objects": len(manifest),
              "total_bytes": sum(x["bytes"] for x in manifest), "all_hashes_match": True, "manifest": manifest}
    (ROOT / "results/hw2-migration.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print("Migrated and verified", len(manifest), "objects")


if __name__ == "__main__":
    main()
