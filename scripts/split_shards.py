#!/usr/bin/env python3
import json,os,glob
ROOT=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
rows=[json.loads(l) for l in open(os.path.join(ROOT,"data/programs.jsonl")) if l.strip()]
# chunk oversized rows
chunked=[]
for r in rows:
    if len(json.dumps(r))<=3_000_000: chunked.append(r); continue
    comments=r.get("comments") or []; questions=r.get("questions") or []; replies=r.get("replies") or {}
    # split comments+questions into slices of 200, replies attached by key slice
    keys=list(replies.keys())
    slices=[]
    for i in range(0,max(len(comments),1),200): slices.append({"comments":comments[i:i+200],"questions":[],"replies":{}})
    for i in range(0,len(questions),200): slices.append({"comments":[],"questions":questions[i:i+200],"replies":{}})
    for i in range(0,len(keys),100): slices.append({"comments":[],"questions":[],"replies":{k:replies[k] for k in keys[i:i+100]}})
    for j,sl in enumerate(slices):
        chunked.append({"id":r["id"],"chunk":j,"program":r.get("program") if j==0 else None,**sl})
os.makedirs(os.path.join(ROOT,"repo/data"),exist_ok=True)
for f in glob.glob(os.path.join(ROOT,"repo/data/programs-*.jsonl")): os.remove(f)
shard_of={}; cur=[]; size=0; n=1
for r in chunked:
    line=json.dumps(r,ensure_ascii=False)+"\n"
    if size+len(line)>3_200_000 and cur:
        open(os.path.join(ROOT,f"repo/data/programs-{n:04d}.jsonl"),"w").writelines(cur); n+=1; cur=[]; size=0
    shard_of.setdefault(str(r["id"]),[]).append(f"programs-{n:04d}.jsonl")
    cur.append(line); size+=len(line)
if cur: open(os.path.join(ROOT,f"repo/data/programs-{n:04d}.jsonl"),"w").writelines(cur)
idx=json.load(open(os.path.join(ROOT,"site/data/index.json")))
# Enrich index with thumbnail/editor info from crawled program rows so cards
# show real KA thumbnails (site falls back to a generated placeholder).
meta={}
for r in rows:
    prog=r.get("program") or {}
    if prog: meta[str(r["id"])]=(prog.get("imagePath"),(prog.get("revision") or {}).get("editorType"),prog.get("userAuthoredContentType"),prog.get("created"),prog.get("sumVotesIncremented"),prog.get("spinoffCount"))
for p in idx["programs"]:
    m=meta.get(str(p["id"]))
    if m:
        if m[0]: p["imagePath"]=m[0]
        if m[1]: p["editorType"]=m[1]
        if m[2]: p["type"]=m[2]
        if len(m)>3 and m[3]: p["created"]=m[3]
        if len(m)>4 and m[4] is not None: p["votes"]=m[4]
        if len(m)>5 and m[5] is not None: p["spinoffs"]=m[5]
    sh=sorted(set(shard_of.get(str(p["id"]),[]))); p["shard"]=sh[0] if sh else "programs-0001.jsonl"; p["shards"]=sh
# Split the site index into <1.28MB parts so each part packs with a ~3.2MB
# program shard under the 4.5MB push cap (fewer approvals). A single index.json outgrew the
# GitHub push payload limit (HTTP 413 at ~5.3MB). index.json is now a
# small manifest; the site loader assembles parts client-side.
def write_parts(name,items):
    for f in glob.glob(os.path.join(ROOT,f"repo/data/index-{name}-*.json")): os.remove(f)
    parts=[]; cur=[]; size=2
    for it in items:
        l=len(json.dumps(it,ensure_ascii=False))+1
        if size+l>1_280_000 and cur:
            fn=f"index-{name}-{len(parts)+1:04d}.json"; json.dump(cur,open(os.path.join(ROOT,"repo/data",fn),"w"),ensure_ascii=False); parts.append(fn); cur=[]; size=2
        cur.append(it); size+=l
    if cur:
        fn=f"index-{name}-{len(parts)+1:04d}.json"; json.dump(cur,open(os.path.join(ROOT,"repo/data",fn),"w"),ensure_ascii=False); parts.append(fn)
    return parts
# Split crawled profiles into <3.2MB shards too: a single profiles.jsonl
# outgrew the GitHub push payload limit (HTTP 413 at ~5.0MB).
def write_profile_shards():
    for f in glob.glob(os.path.join(ROOT,"repo/data/profiles-*.jsonl")): os.remove(f)
    parts=[]; cur=[]; size=0
    src=os.path.join(ROOT,"data/profiles.jsonl")
    lines=open(src).readlines() if os.path.exists(src) else []
    for line in lines:
        if size+len(line)>3_200_000 and cur:
            fn=f"profiles-{len(parts)+1:04d}.jsonl"; open(os.path.join(ROOT,"repo/data",fn),"w").writelines(cur); parts.append(fn); cur=[]; size=0
        cur.append(line); size+=len(line)
    if cur:
        fn=f"profiles-{len(parts)+1:04d}.jsonl"; open(os.path.join(ROOT,"repo/data",fn),"w").writelines(cur); parts.append(fn)
    return parts
manifest={"generated_at":idx.get("generated_at"),"counts":idx.get("counts"),
 "program_parts":write_parts("programs",idx["programs"]),
 "profile_parts":write_parts("profiles",idx.get("profiles") or []),
 "profile_shards":write_profile_shards()}
json.dump(manifest,open(os.path.join(ROOT,"repo/data/index.json"),"w"))
print(len(rows),"programs",len(chunked),"chunks",n,"shards","index parts",manifest["program_parts"],manifest["profile_parts"])
