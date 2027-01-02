#!/usr/bin/env python3
import sqlite3,json,os,datetime
ROOT=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
c=sqlite3.connect(os.path.join(ROOT,"state.sqlite3")); c.row_factory=sqlite3.Row
for col in ("image_path TEXT","editor_type TEXT","prog_type TEXT"):
    try: c.execute(f"ALTER TABLE programs ADD COLUMN {col}")
    except Exception: pass
progs=[dict(r) for r in c.execute("SELECT id,title,author_kaid AS authorKaid,author_nickname AS authorNickname,votes,spinoffs,url,sorts,done,comments,questions,replies,image_path AS imagePath,editor_type AS editorType,prog_type AS type FROM programs ORDER BY votes DESC, id")]
for p in progs: p["shard"]="programs.jsonl"
profs=[dict(r) for r in c.execute("SELECT kaid,nickname,done FROM profiles ORDER BY kaid")]
idx={"generated_at":datetime.datetime.now(datetime.timezone.utc).isoformat(),"programs":progs,"profiles":profs,
 "counts":{"programs_indexed":len(progs),"programs_crawled":sum(p["done"] for p in progs),"comments":sum((p["comments"] or 0) for p in progs if p["done"]),"questions":sum((p["questions"] or 0) for p in progs if p["done"]),"replies":sum((p["replies"] or 0) for p in progs if p["done"]),"profiles":len(profs)}}
os.makedirs(os.path.join(ROOT,"site/data"),exist_ok=True)
json.dump(idx,open(os.path.join(ROOT,"site/data/index.json"),"w"))
json.dump(idx["counts"],open(os.path.join(ROOT,"manifest.json"),"w"),indent=1)
print(idx["counts"])
