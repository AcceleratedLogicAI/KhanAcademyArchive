#!/usr/bin/env python3
"""Append-only gzip shards for gaps data -> repo/data/gaps-<src>-*.jsonl.gz.b64
Sources: foci, gaps_people, spinoffs, official_spinoffs, badges_catalog.
Same scheme as split_people.py: base64(gzip(JSONL)) text shards, existing
shards never rewritten except the last partial one per source; source rows
already sharded (by count) are skipped. Post keys sha1-hashed in shard copy.
Run AFTER split_shards.py and split_people.py; merges gaps_shards + gaps
counts into repo/data/index.json manifest."""
import json, os, glob, gzip, sqlite3, hashlib, copy, base64, io
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "repo/data")
os.makedirs(DATA, exist_ok=True)
MAX_UNCOMPRESSED = 11_000_000
SOURCES = ["foci", "gaps_people", "spinoffs", "official_spinoffs", "badges_catalog"]

def shard_rows(path):
    raw = base64.b64decode(open(path, "rb").read())
    rows = []
    with gzip.open(io.BytesIO(raw), "rt", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                rows.append(json.loads(line))
    return rows

def write_shard(path, rows):
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0, compresslevel=6) as gz:
        for r in rows:
            gz.write((json.dumps(r, ensure_ascii=False) + "\n").encode("utf-8"))
    with open(path, "wb") as f:
        f.write(base64.encodebytes(buf.getvalue()))

def hash_keys(obj):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "key" and isinstance(v, str) and len(v) > 60:
                obj[k] = hashlib.sha1(v.encode()).hexdigest()
            else:
                hash_keys(v)
    elif isinstance(obj, list):
        for v in obj:
            hash_keys(v)
    return obj

def chunk_row(r):
    r = hash_keys(copy.deepcopy(r))
    if len(json.dumps(r, ensure_ascii=False)) <= 8_000_000:
        return [r]
    # oversized focus row: split discussion lists, keep identity on each chunk
    base = {k: r.get(k) for k in ("focus_id", "kind", "title", "url", "kaid", "nickname")}
    slices = []
    for field in ("comments", "questions", "projecthelp"):
        items = r.get(field) or []
        for i in range(0, max(len(items), 1), 500):
            slices.append({field: items[i:i + 500]})
    replies = r.get("replies") or {}
    keys = list(replies.keys())
    for i in range(0, len(keys), 200):
        slices.append({"replies": {k: replies[k] for k in keys[i:i + 200]}})
    return [{**base, "chunk": j, **sl} for j, sl in enumerate(slices)]

manifest_path = os.path.join(DATA, "index.json")
manifest = json.load(open(manifest_path)) if os.path.exists(manifest_path) else {}
gaps_shards = {}
for src in SOURCES:
    existing = sorted(glob.glob(os.path.join(DATA, f"gaps-{src}-*.jsonl.gz.b64")))
    sharded = 0
    last_rows, last_size = [], 0
    for i, path in enumerate(existing):
        rows = shard_rows(path)
        sharded += sum(1 for r in rows if r.get("chunk", 0) == 0)
        if i == len(existing) - 1:
            last_rows = rows
            last_size = sum(len(json.dumps(r, ensure_ascii=False)) + 1 for r in rows)
    src_path = os.path.join(ROOT, f"data/{src}.jsonl")
    new_rows = []
    if os.path.exists(src_path):
        seen = 0
        for line in open(src_path):
            if not line.strip():
                continue
            seen += 1
            if seen <= sharded:
                continue
            new_rows.extend(chunk_row(json.loads(line)))
    parts = [os.path.basename(p) for p in existing]
    cur, cur_size = list(last_rows), last_size
    cur_name = parts[-1] if parts else None
    def flush():
        global cur, cur_size, cur_name
        if not cur:
            return
        if cur_name is None:
            cur_name = f"gaps-{src}-{len(parts) + 1:04d}.jsonl.gz.b64"
            parts.append(cur_name)
        write_shard(os.path.join(DATA, cur_name), cur)
    for r in new_rows:
        line_len = len(json.dumps(r, ensure_ascii=False)) + 1
        if cur and cur_size + line_len > MAX_UNCOMPRESSED:
            flush()
            cur, cur_size, cur_name = [], 0, None
        cur.append(r); cur_size += line_len
    if new_rows:
        flush()
    gaps_shards[src] = parts
    print(src, len(new_rows), "new chunks;", len(parts), "shards")

manifest["gaps_shards"] = gaps_shards
try:
    c = sqlite3.connect(os.path.join(ROOT, "state.sqlite3"))
    counts = manifest.setdefault("counts", {})
    q = c.execute("SELECT count(*),sum(done),coalesce(sum(comments),0),coalesce(sum(questions),0),coalesce(sum(projecthelp),0),coalesce(sum(replies),0) FROM foci").fetchone()
    counts.update({"foci_known": q[0], "foci_crawled": q[1], "foci_comments": q[2],
                   "foci_questions": q[3], "foci_projecthelp": q[4], "foci_replies": q[5]})
    q = c.execute("SELECT count(*),count(DISTINCT origin_id),coalesce(sum(contest),0),count(DISTINCT CASE WHEN contest THEN origin_id END) FROM spinoff_edges").fetchone()
    counts.update({"spinoff_edges": q[0], "spinoff_origins": q[1], "contest_entries": q[2], "contest_origins": q[3]})
    q = c.execute("SELECT count(*),sum(projecthelp_done),coalesce(sum(ph_questions),0),coalesce(sum(ph_answers),0),sum(badges_done),coalesce(sum(badge_count),0) FROM gaps_people").fetchone()
    counts.update({"gaps_people_done": q[0], "projecthelp_people_checked": q[1], "projecthelp_questions_found": q[2],
                   "projecthelp_answers_found": q[3], "badges_people_checked": q[4], "badges_found": q[5]})
    counts["official_spinoffs_indexed"] = c.execute(
        "SELECT count(*) FROM programs WHERE instr(sorts,'OFFICIAL')>0").fetchone()[0]
except Exception as e:
    print("gaps counts skipped:", e)
json.dump(manifest, open(manifest_path, "w"))
print("gaps shards in manifest:", gaps_shards)
