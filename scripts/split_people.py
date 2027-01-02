#!/usr/bin/env python3
"""Append-only gzip shards for data/people.jsonl -> repo/data/people-*.jsonl.gz.b64

Why gzip + append-only: top community members have 10k-27k posts each; the
first 49 expanded people alone are ~230MB raw JSONL (~50 GitHub push bins).
Gzipped JSONL is ~8x smaller, and append-only shard assignment means each
crawl run only pushes the new/last shard instead of rewriting every shard.
Existing shards are never rewritten except the last (partial) one, which is
recompressed with new rows appended. A person re-expanded later is appended
again; readers dedupe by kaid, latest row wins. Oversized rows are chunked.
Run AFTER split_shards.py (which rewrites repo/data/index.json manifest);
this merges people_shards + people counts into that manifest.
Site readers: fetch shard text, base64-decode, pipe through DecompressionStream('gzip')."""
import json, os, glob, gzip, sqlite3, hashlib, copy, base64, io
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "repo/data")
os.makedirs(DATA, exist_ok=True)
MAX_UNCOMPRESSED = 11_000_000  # ~3MB gzipped (ratio ~3.6x; encrypted post keys), packs under 4.5MB push cap

def shard_rows(path):
    # Shards are base64(gzip(JSONL)) text: the GitHub push connector only
    # accepts UTF-8 files, so binary .gz cannot be pushed.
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

def chunk_row(r):
    # Shard copy only: KA post keys are ~280 chars of incompressible encrypted
    # text and half the gzipped size. Replace with sha1 (stable identity/dedupe);
    # full keys remain in local data/people.jsonl.
    r = copy.deepcopy(r)
    for posts in (r.get("discussion") or {}).values():
        for p in posts:
            if p.get("key"):
                p["key"] = hashlib.sha1(p["key"].encode()).hexdigest()
    if len(json.dumps(r, ensure_ascii=False)) <= 8_000_000:
        return [r]
    disc = r.get("discussion") or {}
    slices = []
    for ftype, posts in disc.items():
        for i in range(0, max(len(posts), 1), 2000):
            slices.append({ftype: posts[i:i + 2000]})
    return [{"kaid": r["kaid"], "nickname": r.get("nickname"), "chunk": j,
             "statistics": r.get("statistics") if j == 0 else None,
             "program_ids": r.get("program_ids") if j == 0 else [],
             "programs": r.get("programs") if j == 0 else [],
             "discussion": sl, "counts": r.get("counts") if j == 0 else None}
            for j, sl in enumerate(slices)]

# existing shards: which kaids (and row counts) are already sharded
existing = sorted(glob.glob(os.path.join(DATA, "people-*.jsonl.gz.b64")))
sharded_counts = {}
# Site people index: kaid -> {nickname, shards containing them, counts}.
# Without it a profile page would have to fetch every people shard
# (~1.5MB each) just to find one person's discussion activity.
people_index = {}
def index_row(r, shard_name):
    e = people_index.setdefault(r["kaid"], {"n": r.get("nickname"), "s": [], "c": None})
    if shard_name not in e["s"]:
        e["s"].append(shard_name)
    if r.get("nickname"):
        e["n"] = r["nickname"]
    if r.get("counts"):  # chunk 0 / unchunked rows; latest expansion wins
        e["c"] = r["counts"]
last_rows, last_size = [], 0
for i, path in enumerate(existing):
    rows = shard_rows(path)
    for r in rows:
        index_row(r, os.path.basename(path))
        if r.get("chunk", 0) == 0:
            sharded_counts[r["kaid"]] = sharded_counts.get(r["kaid"], 0) + 1
    if i == len(existing) - 1:
        last_rows = rows
        last_size = sum(len(json.dumps(r, ensure_ascii=False)) + 1 for r in rows)

# source rows in append order; skip the first N occurrences already sharded
src = os.path.join(ROOT, "data/people.jsonl")
seen = {}
new_rows = []
if os.path.exists(src):
    for line in open(src):
        if not line.strip():
            continue
        r = json.loads(line)
        seen[r["kaid"]] = seen.get(r["kaid"], 0) + 1
        if seen[r["kaid"]] <= sharded_counts.get(r["kaid"], 0):
            continue
        new_rows.extend(chunk_row(r))

parts = [os.path.basename(p) for p in existing]
cur, cur_size = list(last_rows), last_size
cur_name = parts[-1] if parts else None
def flush():
    global cur, cur_size, cur_name
    if not cur:
        return
    if cur_name is None:
        cur_name = f"people-{len(parts) + 1:04d}.jsonl.gz.b64"
        parts.append(cur_name)
    write_shard(os.path.join(DATA, cur_name), cur)
for r in new_rows:
    line_len = len(json.dumps(r, ensure_ascii=False)) + 1
    if cur and cur_size + line_len > MAX_UNCOMPRESSED:
        flush()
        cur, cur_size, cur_name = [], 0, None
    if cur_name is None:
        cur_name = f"people-{len(parts) + 1:04d}.jsonl.gz.b64"
        parts.append(cur_name)
    index_row(r, cur_name)
    cur.append(r); cur_size += line_len
if new_rows:
    flush()

with open(os.path.join(DATA, "index-people.json"), "w") as f:
    json.dump({"people": people_index}, f, ensure_ascii=False, separators=(",", ":"))

mpath = os.path.join(DATA, "index.json")
manifest = json.load(open(mpath)) if os.path.exists(mpath) else {}
manifest["people_shards"] = parts
manifest["people_index"] = "index-people.json"
try:
    c = sqlite3.connect(os.path.join(ROOT, "state.sqlite3"))
    q = c.execute("""SELECT count(*),sum(is_author),sum(is_commenter),
        sum(programs_done AND discussion_done),coalesce(sum(programs_found),0),
        coalesce(sum(posts_found),0) FROM people""").fetchone()
    manifest.setdefault("counts", {}).update({
        "people_known": q[0], "people_authors": q[1], "people_commenters": q[2],
        "people_expanded": q[3], "people_programs_found": q[4], "people_posts_found": q[5]})
except Exception as e:
    print("people counts skipped:", e)
json.dump(manifest, open(mpath, "w"))
print(len(new_rows), "new people chunks;", len(parts), "people shards", parts)
