#!/usr/bin/env python3
"""Resumable Khan Academy social archive crawler.
Phases: enumerate (hotlist TOP/HOT/RECENT) -> programs (code+feedback+replies) -> profiles
State: state.sqlite3 ; output: data/*.jsonl shards. Rate-limited, backoff on 429/5xx.
Usage: crawler.py enumerate --sort TOP --pages 50
       crawler.py programs --limit 500
       crawler.py profiles --limit 500
       crawler.py stats
"""
import argparse, json, os, sqlite3, sys, time, urllib.request, urllib.error, threading
from concurrent.futures import ThreadPoolExecutor
ROOT=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
Q=json.load(open(os.path.join(ROOT,"safelist-queries.json")))
DB=os.path.join(ROOT,"state.sqlite3")
_lock=threading.Lock(); _last=[0.0]; RATE=float(os.environ.get("KA_RATE","3"))  # req/sec global
def throttle():
    with _lock:
        now=time.time(); wait=_last[0]+1.0/RATE-now
        if wait>0: time.sleep(wait)
        _last[0]=time.time()
def call(op,variables,retries=5):
    for i in range(retries):
        throttle()
        req=urllib.request.Request(f"https://www.khanacademy.org/api/internal/graphql/{op}",
            data=json.dumps({"operationName":op,"query":Q[op],"variables":variables}).encode(),
            headers={"Content-Type":"application/json","User-Agent":"KhanAcademyArchive/1.0 (preserving social features before 2027-02-24 deletion)"})
        try:
            with urllib.request.urlopen(req,timeout=60) as r: return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code in (429,500,502,503,504) and i<retries-1: time.sleep(min(60,2**i*2)); continue
            raise
        except Exception:
            if i<retries-1: time.sleep(min(60,2**i*2)); continue
            raise
def db():
    c=sqlite3.connect(DB); c.execute("PRAGMA journal_mode=WAL")
    c.executescript("""CREATE TABLE IF NOT EXISTS programs(id TEXT PRIMARY KEY,title TEXT,author_kaid TEXT,author_nickname TEXT,votes INT,spinoffs INT,url TEXT,sorts TEXT,done INT DEFAULT 0,comments INT,questions INT,replies INT,error TEXT);
    CREATE TABLE IF NOT EXISTS cursors(sort TEXT PRIMARY KEY,cursor TEXT,pages INT,complete INT);
    CREATE TABLE IF NOT EXISTS profiles(kaid TEXT PRIMARY KEY,nickname TEXT,done INT DEFAULT 0,error TEXT);""")
    for col in ("image_path TEXT","editor_type TEXT","prog_type TEXT"):
        try: c.execute(f"ALTER TABLE programs ADD COLUMN {col}")
        except Exception: pass
    return c
def append_jsonl(name,obj):
    with _lock:
        with open(os.path.join(ROOT,"data",name),"a") as f: f.write(json.dumps(obj,ensure_ascii=False)+"\n")
def enumerate_sort(sort,pages):
    c=db(); row=c.execute("SELECT cursor,pages,complete FROM cursors WHERE sort=?",(sort,)).fetchone()
    cursor,pdone,complete=row if row else (None,0,0)
    if complete: print(sort,"complete"); return
    for p in range(pages):
        d=call("hotlist",{"onlyOfficialProjectSpinoffs":False,"sort":sort,"pageInfo":{"itemsPerPage":100,"cursor":cursor}})
        lt=d["data"]["listTopPrograms"]; progs=lt["programs"]
        for pr in progs:
            c.execute("INSERT INTO programs(id,title,author_kaid,author_nickname,votes,spinoffs,url,sorts,image_path) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET votes=excluded.votes,image_path=COALESCE(excluded.image_path,programs.image_path),sorts=CASE WHEN instr(sorts,excluded.sorts)>0 THEN sorts ELSE sorts||','||excluded.sorts END",
              (pr["id"],pr.get("translatedTitle"),(pr.get("author") or {}).get("kaid"),pr.get("authorNickname"),pr.get("sumVotesIncremented"),pr.get("displayableSpinoffCount"),pr.get("url"),sort,pr.get("imagePath")))
            if (pr.get("author") or {}).get("kaid"):
                c.execute("INSERT OR IGNORE INTO profiles(kaid,nickname) VALUES(?,?)",(pr["author"]["kaid"],pr.get("authorNickname")))
        cursor=lt.get("cursor"); pdone+=1; complete=1 if lt.get("complete") or not progs else 0
        c.execute("INSERT INTO cursors VALUES(?,?,?,?) ON CONFLICT(sort) DO UPDATE SET cursor=excluded.cursor,pages=excluded.pages,complete=excluded.complete",(sort,cursor,pdone,complete))
        c.commit(); print(sort,"page",pdone,"+",len(progs),"complete",bool(complete),flush=True)
        if complete: break
def feedback_all(pid,ftype):
    out=[]; cursor=None
    while True:
        d=call("feedbackQuery",{"topicId":pid,"focusKind":"Scratchpad","cursor":cursor,"limit":100,"feedbackType":ftype,"currentSort":1})
        f=(d.get("data") or {}).get("feedback") or {}
        batch=f.get("feedback") or []; out.extend(batch); cursor=f.get("cursor")
        if f.get("isComplete") or not batch or not cursor: break
    return out
def crawl_program(row):
    pid=row[0]
    try:
        prog=call("programQuery",{"programId":pid}).get("data",{}).get("programById")
        comments=feedback_all(pid,"COMMENT"); questions=feedback_all(pid,"QUESTION")
        replies={}
        for post in comments+questions:
            if post.get("replyCount"):
                try:
                    rr=[]; cur=None
                    while True:
                        d=call("getFeedbackRepliesPage",{"postKey":post["key"],"cursor":cur,"limit":100}).get("data",{}).get("feedbackRepliesPaginated") or {}
                        rr.extend(d.get("feedback") or []); cur=d.get("cursor")
                        if d.get("isComplete") or not d.get("feedback") or not cur: break
                    replies[post["key"]]=rr
                except Exception as e: replies[post["key"]]={"error":str(e)}
        append_jsonl("programs.jsonl",{"id":pid,"crawled_at":time.time(),"program":prog,"comments":comments,"questions":questions,"replies":replies})
        # queue profiles
        kaids=set()
        for post in comments+questions:
            if (post.get("author") or {}).get("kaid"): kaids.add((post["author"]["kaid"],post["author"].get("nickname")))
            for a in post.get("answers") or []:
                if (a.get("author") or {}).get("kaid"): kaids.add((a["author"]["kaid"],a["author"].get("nickname")))
        for v in replies.values():
            if isinstance(v,list):
                for r in v:
                    if (r.get("author") or {}).get("kaid"): kaids.add((r["author"]["kaid"],r["author"].get("nickname")))
        c=db()
        for k,n in kaids: c.execute("INSERT OR IGNORE INTO profiles(kaid,nickname) VALUES(?,?)",(k,n))
        nr=sum(len(v) for v in replies.values() if isinstance(v,list))
        c.execute("UPDATE programs SET done=1,comments=?,questions=?,replies=?,error=NULL,image_path=COALESCE(?,image_path),editor_type=?,prog_type=? WHERE id=?",(len(comments),len(questions),nr,(prog or {}).get("imagePath"),((prog or {}).get("revision") or {}).get("editorType"),(prog or {}).get("userAuthoredContentType"),pid)); c.commit(); c.close()
        return pid,len(comments),len(questions),nr
    except Exception as e:
        c=db(); c.execute("UPDATE programs SET error=? WHERE id=?",(str(e)[:300],pid)); c.commit(); c.close()
        return pid,"ERR",str(e)[:120],0
def crawl_programs(limit,workers=3):
    c=db(); rows=c.execute("SELECT id FROM programs WHERE done=0 ORDER BY votes DESC LIMIT ?",(limit,)).fetchall(); c.close()
    print("crawling",len(rows),"programs (votes desc)")
    done=0
    with ThreadPoolExecutor(workers) as ex:
        for r in ex.map(crawl_program,rows):
            done+=1; print(done,r,flush=True)
def crawl_profile(row):
    kaid=row[0]
    try:
        d=call("getFullUserProfile",{"kaid":kaid})
        append_jsonl("profiles.jsonl",{"kaid":kaid,"crawled_at":time.time(),"profile":(d.get("data") or {}).get("user")})
        c=db(); c.execute("UPDATE profiles SET done=1 WHERE kaid=?",(kaid,)); c.commit(); c.close(); return kaid,"ok"
    except Exception as e:
        c=db(); c.execute("UPDATE profiles SET error=? WHERE kaid=?",(str(e)[:300],kaid)); c.commit(); c.close(); return kaid,str(e)[:100]
def crawl_profiles(limit,workers=3):
    c=db(); rows=c.execute("SELECT kaid FROM profiles WHERE done=0 LIMIT ?",(limit,)).fetchall(); c.close()
    with ThreadPoolExecutor(workers) as ex:
        for i,r in enumerate(ex.map(crawl_profile,rows),1): print(i,r,flush=True)
def stats():
    c=db()
    for q in ["SELECT count(*) FROM programs","SELECT count(*) FROM programs WHERE done=1","SELECT coalesce(sum(comments),0),coalesce(sum(questions),0),coalesce(sum(replies),0) FROM programs WHERE done=1","SELECT count(*) FROM profiles","SELECT count(*) FROM profiles WHERE done=1","SELECT sort,pages,complete FROM cursors"]:
        print(q,c.execute(q).fetchall())
if __name__=="__main__":
    ap=argparse.ArgumentParser(); ap.add_argument("cmd"); ap.add_argument("--sort",default="TOP"); ap.add_argument("--pages",type=int,default=10); ap.add_argument("--limit",type=int,default=100)
    a=ap.parse_args()
    if a.cmd=="enumerate": enumerate_sort(a.sort,a.pages)
    elif a.cmd=="programs": crawl_programs(a.limit)
    elif a.cmd=="profiles": crawl_profiles(a.limit)
    elif a.cmd=="stats": stats()
