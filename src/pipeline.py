"""HW3 pair counter, CSV-safe partitioning and deterministic S3 map/reduce."""
import argparse
import csv
import hashlib
import io
import itertools
import json
import math
import os
from pathlib import Path
import time
from collections import Counter

BUCKET = "hh-lake"
KEY = "java_developer_csv/java_vacancies.csv"
PREFIX = "hw5"


def normalize_skills(value):
    # Identical to HW3 src/mapreduce_chunked.py.
    return sorted({s.strip().casefold() for s in (value or "").split(";") if s.strip()})


def count_pairs(rows):
    pairs, total, with_skills = Counter(), 0, 0
    for row in rows:
        total += 1
        skills = normalize_skills(row.get("key_skills", ""))
        with_skills += bool(skills)
        pairs.update(itertools.combinations(skills, 2))
    return pairs, total, with_skills


def read_pairs(text):
    rows = csv.DictReader(io.StringIO(text))
    return Counter({(r["skill_1"], r["skill_2"]): int(r["vacancy_count"]) for r in rows})


def pairs_csv(counter, top=None):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(["skill_1", "skill_2", "vacancy_count"])
    items = sorted(counter.items(), key=lambda item: (-item[1], item[0]))
    for (a, b), count in items[:top]:
        writer.writerow([a, b, count])
    return stream.getvalue()


def s3_client():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"],
                        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))


def put(s3, key, content):
    s3.put_object(Bucket=BUCKET, Key=key, Body=content.encode("utf-8") if isinstance(content, str) else content)


def fetch(s3, key):
    response = s3.get_object(Bucket=BUCKET, Key=key)
    try:
        return response["Body"].read()
    finally:
        response["Body"].close()


def memory():
    import resource
    values = {"peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024}
    for name in ("memory.peak", "memory.current", "memory.max"):
        path = Path("/sys/fs/cgroup") / name
        if path.exists():
            raw = path.read_text().strip()
            values[name.replace(".", "_")] = int(raw) if raw.isdigit() else raw
    return values


def verify(counter, baseline):
    expected = read_pairs(Path(baseline).read_text(encoding="utf-8-sig"))
    result = {"all_pairs_match_hw3": counter == expected,
              "top10_match_hw3": pairs_csv(counter, 10) == pairs_csv(expected, 10),
              "unique_pairs": len(counter), "baseline_unique_pairs": len(expected)}
    if not result["all_pairs_match_hw3"]:
        raise ValueError(f"HW3 mismatch: {result}")
    return result


def local(args):
    started = time.perf_counter()
    with Path(args.input).open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if "key_skills" not in (reader.fieldnames or []):
            raise ValueError("CSV must contain key_skills")
        counter, total, skilled = count_pairs(reader)
    result = {"mode": "local", "rows": total, "rows_with_skills": skilled,
              "elapsed_seconds": time.perf_counter() - started, **verify(counter, args.baseline), **memory()}
    print(json.dumps(result, ensure_ascii=False), flush=True)
    print(pairs_csv(counter, 10), flush=True)


def seed(args):
    s3 = s3_client()
    buckets = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    if BUCKET not in buckets:
        s3.create_bucket(Bucket=BUCKET)
    path = Path(args.input)
    s3.upload_file(str(path), BUCKET, KEY)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    downloaded = hashlib.sha256(fetch(s3, KEY)).hexdigest()
    if digest != downloaded:
        raise ValueError("S3 migration checksum mismatch")
    json_files = sorted(Path(args.json_dir).rglob("*.json")) if args.json_dir else []
    for file in json_files:
        s3.upload_file(str(file), BUCKET, "json_1000/" + file.relative_to(args.json_dir).as_posix())
    print(json.dumps({"mode": "seed", "source_bytes": path.stat().st_size,
                      "source_sha256": digest, "s3_sha256": downloaded, "json_objects": len(json_files)}), flush=True)


def split(args):
    s3 = s3_client()
    raw = fetch(s3, KEY)
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
    streams = [io.StringIO(newline="") for _ in range(args.parts)]
    writers = [csv.DictWriter(s, fieldnames=reader.fieldnames) for s in streams]
    for writer in writers:
        writer.writeheader()
    counts = [0] * args.parts
    # Split parsed logical records: descriptions can contain quoted newlines.
    for index, row in enumerate(reader):
        part = index % args.parts
        writers[part].writerow(row)
        counts[part] += 1
    manifest = {"source_key": KEY, "source_sha256": hashlib.sha256(raw).hexdigest(),
                "parts": [], "rows": sum(counts)}
    for index, stream in enumerate(streams):
        data = stream.getvalue().encode("utf-8")
        key = f"{PREFIX}/parts/{index}.csv"
        put(s3, key, data)
        manifest["parts"].append({"key": key, "rows": counts[index], "sha256": hashlib.sha256(data).hexdigest()})
    put(s3, f"{PREFIX}/manifest.json", json.dumps(manifest))
    print(json.dumps(manifest), flush=True)


def worker(args):
    s3 = s3_client()
    index = int(os.environ["JOB_COMPLETION_INDEX"])
    manifest = json.loads(fetch(s3, f"{PREFIX}/manifest.json"))
    part = manifest["parts"][index]
    raw = fetch(s3, part["key"])
    if hashlib.sha256(raw).hexdigest() != part["sha256"]:
        raise ValueError("Partition checksum mismatch")
    started = time.perf_counter()
    counter, total, skilled = count_pairs(csv.DictReader(io.StringIO(raw.decode("utf-8"), newline="")))
    if total != part["rows"]:
        raise ValueError("Partition row count mismatch")
    # Fixed object key makes repeated Indexed Job attempts idempotent.
    put(s3, f"{PREFIX}/partial/{index}.csv", pairs_csv(counter))
    stats = {"index": index, "rows": total, "rows_with_skills": skilled,
             "elapsed_seconds": time.perf_counter() - started, **memory()}
    put(s3, f"{PREFIX}/partial/{index}.json", json.dumps(stats))
    print(json.dumps(stats), flush=True)


def reduce(args):
    s3 = s3_client()
    manifest = json.loads(fetch(s3, f"{PREFIX}/manifest.json"))
    counter, rows, stats = Counter(), 0, []
    for index, part in enumerate(manifest["parts"]):
        item = json.loads(fetch(s3, f"{PREFIX}/partial/{index}.json"))
        if item["index"] != index or item["rows"] != part["rows"]:
            raise ValueError("Missing or inconsistent partition")
        rows += item["rows"]
        stats.append(item)
        counter.update(read_pairs(fetch(s3, f"{PREFIX}/partial/{index}.csv").decode("utf-8")))
    if rows != manifest["rows"]:
        raise ValueError("Lost rows")
    result = {"rows": rows, "workers": stats, **verify(counter, args.baseline), **memory()}
    for name, content in [("skill_pairs.csv", pairs_csv(counter)), ("top10.csv", pairs_csv(counter, 10)),
                          ("verification.json", json.dumps(result, indent=2))]:
        put(s3, f"{PREFIX}/results/{name}", content)
        print(f"ARTIFACT {name}\n{content}" if name != "skill_pairs.csv" else f"SAVED {name}", flush=True)


def export(args):
    s3 = s3_client()
    target = Path(args.output)
    target.mkdir(parents=True, exist_ok=True)
    for name in ("skill_pairs.csv", "top10.csv", "verification.json"):
        (target / name).write_bytes(fetch(s3, f"{PREFIX}/results/{name}"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["local", "seed", "split", "worker", "reduce", "export"])
    parser.add_argument("--input", default="/datasets/java_vacancies.csv")
    parser.add_argument("--baseline", default="baseline/hw3_skill_pairs.csv")
    parser.add_argument("--json-dir")
    parser.add_argument("--parts", type=int, default=4)
    parser.add_argument("--output", default="results")
    args = parser.parse_args()
    if args.parts < 1:
        parser.error("--parts must be positive")
    globals()[args.mode](args)


if __name__ == "__main__":
    main()
