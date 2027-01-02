#!/usr/bin/env python3
"""Resumable Khan Academy social archive crawler.
Phases: enumerate (hotlist TOP/HOT/RECENT) -> programs (code+feedback+replies) -> profiles
        -> people (every author/commenter of crawled programs: ALL their programs
           queued with people_priority + ALL their discussion activity saved)
State: state.sqlite3 ; output: data/*.jsonl shards. Rate-limited, backoff on 429/5xx.
Mutating phases take an exclusive file lock (.crawl.lock) so cron/manual runs
serialize instead of clobbering the DB or appending duplicate rows.
Usage: crawler.py enumerate --sort TOP --pages 50
       crawler.py programs --limit 500 [--people-first]
       crawler.py profiles --limit 500
       crawler.py people-seed          # (re)seed people queue from crawled data
       crawler.py people --limit 40    # seed tail, then expand N people
       crawler.py stats
"""
import argparse, fcntl, json, os, sqlite3, sys, time, urllib.request, urllib.error, threading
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
    c=sqlite3.connect(DB,timeout=60); c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA busy_timeout=60000")
    c.executescript("""CREATE TABLE IF NOT EXISTS programs(id TEXT PRIMARY KEY,title TEXT,author_kaid TEXT,author_nickname TEXT,votes INT,spinoffs INT,url TEXT,sorts TEXT,done INT DEFAULT 0,comments INT,questions INT,replies INT,error TEXT);
    CREATE TABLE IF NOT EXISTS cursors(sort TEXT PRIMARY KEY,cursor TEXT,pages INT,complete INT);
    CREATE TABLE IF NOT EXISTS profiles(kaid TEXT PRIMARY KEY,nickname TEXT,done INT DEFAULT 0,error TEXT);
    CREATE TABLE IF NOT EXISTS people(kaid TEXT PRIMARY KEY,nickname TEXT,is_author INT DEFAULT 0,is_commenter INT DEFAULT 0,
      activity INT DEFAULT 0,author_votes INT DEFAULT 0,programs_done INT DEFAULT 0,discussion_done INT DEFAULT 0,
      programs_found INT,posts_found INT,attempts INT DEFAULT 0,error TEXT,updated REAL);
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT);
    CREATE TABLE IF NOT EXISTS foci(focus_id TEXT,kind TEXT,title TEXT,url TEXT,seen_posts INT DEFAULT 0,
      done INT DEFAULT 0,comments INT,questions INT,projecthelp INT,replies INT,attempts INT DEFAULT 0,error TEXT,
      PRIMARY KEY(focus_id,kind));
    CREATE TABLE IF NOT EXISTS spinoff_edges(origin_id TEXT,spinoff_id TEXT,origin_title TEXT,contest INT DEFAULT 0,
      PRIMARY KEY(origin_id,spinoff_id));
    CREATE TABLE IF NOT EXISTS gaps_people(kaid TEXT PRIMARY KEY,projecthelp_done INT DEFAULT 0,ph_questions INT,
      ph_answers INT,badges_done INT DEFAULT 0,badge_count INT,attempts INT DEFAULT 0,error TEXT,updated REAL);""")
    for col in ("image_path TEXT","editor_type TEXT","prog_type TEXT","people_priority INT DEFAULT 0"):
        try: c.execute(f"ALTER TABLE programs ADD COLUMN {col}")
        except Exception: pass
    return c
_lockfh=None
def acquire_lock():
    """Serialize mutating phases across processes (cron vs manual)."""
    global _lockfh
    _lockfh=open(os.path.join(ROOT,".crawl.lock"),"a+")
    try: fcntl.flock(_lockfh,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:
        print("waiting for crawl lock (another crawl phase is running)...",flush=True)
        fcntl.flock(_lockfh,fcntl.LOCK_EX)
    print("crawl lock acquired",flush=True)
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
def crawl_programs(limit,workers=3,people_first=False):
    c=db()
    order="COALESCE(people_priority,0) DESC, votes DESC" if people_first else "votes DESC"
    rows=c.execute(f"SELECT id FROM programs WHERE done=0 ORDER BY {order} LIMIT ?",(limit,)).fetchall(); c.close()
    print("crawling",len(rows),"programs",("(people-first, then votes)" if people_first else "(votes desc)"))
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
# ---------- people expansion ----------
# One expansion level from the crawled set, continuously re-seeded: authors of
# crawled programs first (by votes), then commenters (by activity in crawled
# programs). For each person: enumerate ALL their programs (queued into
# `programs` with people_priority=1 so `programs --people-first` crawls them)
# and save ALL their discussion activity (comments/questions/answers/replies
# via feedbackForAuthor) to data/people.jsonl. Resumable via people table
# done flags + attempts; seeding tail-scans data/programs.jsonl from a byte
# watermark so activity is never double-counted.
def _upsert_person(c,kaid,nickname,is_author=0,is_commenter=0,activity=0,author_votes=0):
    if not kaid: return
    c.execute("""INSERT INTO people(kaid,nickname,is_author,is_commenter,activity,author_votes)
      VALUES(?,?,?,?,?,?) ON CONFLICT(kaid) DO UPDATE SET
      nickname=COALESCE(excluded.nickname,people.nickname),
      is_author=max(people.is_author,excluded.is_author),
      is_commenter=max(people.is_commenter,excluded.is_commenter),
      activity=people.activity+excluded.activity,
      author_votes=max(people.author_votes,excluded.author_votes)""",
      (kaid,nickname,is_author,is_commenter,activity,author_votes))
    c.execute("INSERT OR IGNORE INTO profiles(kaid,nickname) VALUES(?,?)",(kaid,nickname))
def seed_people():
    c=db()
    # authors of crawled programs (idempotent: author_votes takes max)
    for kaid,nick,votes in c.execute("""SELECT author_kaid,max(author_nickname),sum(votes) FROM programs
        WHERE done=1 AND author_kaid IS NOT NULL GROUP BY author_kaid"""):
        _upsert_person(c,kaid,nick,is_author=1,author_votes=votes or 0)
    c.commit()
    # commenters: tail-scan programs.jsonl from watermark, complete lines only
    path=os.path.join(ROOT,"data/programs.jsonl")
    row=c.execute("SELECT value FROM meta WHERE key='people_seed_offset'").fetchone()
    offset=int(row[0]) if row else 0; size=os.path.getsize(path)
    if size<offset:
        print("WARN programs.jsonl shrank; keeping watermark, not rescanning",flush=True); offset=size
    scanned=0; counts={}
    if size>offset:
        with open(path,"rb") as f:
            f.seek(offset)
            while True:
                pos=f.tell(); line=f.readline()
                if not line or not line.endswith(b"\n"): break  # partial tail: leave for next seed
                offset=f.tell(); scanned+=1
                try: r=json.loads(line)
                except Exception: continue
                def bump(author):
                    k=(author or {}).get("kaid")
                    if k: counts[k]=[counts.get(k,[0,None])[0]+1,(author or {}).get("nickname") or counts.get(k,[0,None])[1]]
                prog=r.get("program") or {}
                bump(prog.get("creatorProfile"))
                for post in (r.get("comments") or [])+(r.get("questions") or []):
                    bump(post.get("author"))
                    for a in post.get("answers") or []: bump(a.get("author"))
                for v in (r.get("replies") or {}).values():
                    if isinstance(v,list):
                        for rep in v: bump(rep.get("author"))
        for kaid,(n,nick) in counts.items():
            _upsert_person(c,kaid,nick,is_commenter=1,activity=n)
        c.execute("INSERT INTO meta VALUES('people_seed_offset',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(str(offset),))
        c.commit()
    tot=c.execute("SELECT count(*),sum(is_author),sum(is_commenter),sum(programs_done AND discussion_done) FROM people").fetchone()
    c.close()
    print(f"people seed: scanned {scanned} new program rows, {len(counts)} active people in tail; "
          f"queue total={tot[0]} authors={tot[1]} commenters={tot[2]} fully_done={tot[3]}",flush=True)
    return tot
def person_programs(kaid):
    out=[]; cursor=None
    while True:
        d=call("projectsAuthoredByUser",{"kaid":kaid,"pageInfo":{"itemsPerPage":100,"cursor":cursor},"sort":"TOP"})
        if d.get("errors"): raise RuntimeError(str(d["errors"])[:200])
        p=((d.get("data") or {}).get("user") or {}).get("programs") or {}
        out.extend(p.get("programs") or []); cursor=p.get("cursor")
        if p.get("complete") or not p.get("programs") or not cursor: break
    return out
_POST_KEEP=("key","content","date","sumVotesIncremented","replyCount","feedbackType",
  "focus","focusUrl","deleted","appearsAsDeleted","qualityKind","fromVideoAuthor","question")
def _trim_post(p):
    # Full KA post objects are ~1.4KB (encrypted expandKeys, flags, avatars);
    # keep the preservation-relevant fields so people shards stay pushable.
    t={k:p.get(k) for k in _POST_KEEP if p.get(k) is not None}
    a=p.get("author") or {}; t["author"]={"kaid":a.get("kaid"),"nickname":a.get("nickname")}
    return t
def person_discussion(kaid):
    disc={}
    for ftype in ("COMMENT","QUESTION","ANSWER","REPLY"):
        out=[]; cursor=None
        while True:
            d=call("feedbackForAuthor",{"kaid":kaid,"feedbackType":ftype,"cursor":cursor,"limit":500,"sort":2})
            if d.get("errors"): raise RuntimeError(ftype+" "+str(d["errors"])[:200])
            f=(d.get("data") or {}).get("feedbackForAuthor") or {}
            out.extend(_trim_post(p) for p in (f.get("feedback") or [])); cursor=f.get("cursor")
            if f.get("isComplete") or not f.get("feedback") or not cursor: break
        disc[ftype]=out
    return disc
def expand_person(row):
    kaid,nickname=row
    try:
        stats_d=call("userStatisticsQuery",{"kaid":kaid})
        statistics=((stats_d.get("data") or {}).get("userSummary") or {}).get("statistics")
        progs=person_programs(kaid); disc=person_discussion(kaid)
        posts=sum(len(v) for v in disc.values())
        c=db(); new=0
        for pr in progs:
            cur=c.execute("""INSERT INTO programs(id,title,author_kaid,author_nickname,votes,spinoffs,url,sorts,image_path,people_priority)
              VALUES(?,?,?,?,?,?,?,?,?,1) ON CONFLICT(id) DO UPDATE SET votes=excluded.votes,
              image_path=COALESCE(excluded.image_path,programs.image_path),people_priority=1,
              sorts=CASE WHEN instr(sorts,'AUTHOR')>0 THEN sorts ELSE sorts||',AUTHOR' END""",
              (pr["id"],pr.get("translatedTitle"),kaid,pr.get("authorNickname") or nickname,
               pr.get("sumVotesIncremented"),pr.get("displayableSpinoffCount"),pr.get("url"),"AUTHOR",pr.get("imagePath")))
            new+=cur.rowcount if cur.lastrowid else 0
        c.commit(); c.close()
        append_jsonl("people.jsonl",{"kaid":kaid,"nickname":nickname,"crawled_at":time.time(),
            "statistics":statistics,"program_ids":[p["id"] for p in progs],"programs":progs,
            "discussion":disc,"counts":{"programs":len(progs),"posts":posts,
            **{k.lower():len(v) for k,v in disc.items()}}})
        c=db(); c.execute("""UPDATE people SET programs_done=1,discussion_done=1,programs_found=?,posts_found=?,
            attempts=attempts+1,error=NULL,updated=? WHERE kaid=?""",(len(progs),posts,time.time(),kaid))
        c.commit(); c.close()
        return kaid,len(progs),posts
    except Exception as e:
        c=db(); c.execute("UPDATE people SET attempts=attempts+1,error=?,updated=? WHERE kaid=?",
            (str(e)[:300],time.time(),kaid)); c.commit(); c.close()
        return kaid,"ERR",str(e)[:120]
def expand_people(limit,workers=3):
    seed_people()
    c=db(); rows=c.execute("""SELECT kaid,nickname FROM people
        WHERE NOT (programs_done AND discussion_done) AND attempts<5
        ORDER BY is_author DESC,author_votes DESC,activity DESC LIMIT ?""",(limit,)).fetchall(); c.close()
    print("expanding",len(rows),"people (authors by votes, then commenters by activity)",flush=True)
    with ThreadPoolExecutor(workers) as ex:
        for i,r in enumerate(ex.map(expand_person,rows),1): print(i,r,flush=True)

# ---------- gaps expansion (Mirza 2027-01-02: "do those as well") ----------
# Project-help feedback, spin-off lists, fuller badges/bios/profiles,
# video/article/etc discussions, contest entries.
# API findings 2027-01-02 (safelist-only GraphQL, arbitrary ops 403):
# - feedbackQuery works for non-Scratchpad foci (Video/Article/Talkthrough/
#   Project/Interactive/YouTubeVideo) with focus id+kind -> foci phase.
# - PROJECT_HELP_QUESTION/ANSWER are valid feedbackType values but return
#   feedback:null via feedbackForAuthor and empty via feedbackQuery even for
#   users whose statistics show 16k projectanswers (phil) -> captured anyway
#   per person/focus with counts recorded, so the gap is quantified and any
#   future API change is picked up. Statistics (projectquestions/answers)
#   are saved in gaps_people rows + people rows.
# - listTopProgramSpinoffs: every SpinoffOrigin shape tried 400s -> spin-off
#   lists are derived from originScratchpad of crawled programs (edges table
#   + data/spinoffs.jsonl), origin programs queued for crawl. One API probe
#   per gaps-seed run records whether it started working.
# - Contest entries = spin-offs of "Contest: ..." origins (contest flag)
#   plus official-project-spinoffs hotlist enumeration (official phase).
# - Badges: getPublicBadgesForProfiles returns badges:null and badgeCounts
#   null for sampled users (may already be gone/private); attempt + full
#   badge catalog (getAllBadgesFull, 1785) saved. Bios/avatar/widgets via
#   gaps_people; full profiles remain the profiles phase (bio already there).
# - Deleted/private content is unreachable via the public API: not saved.
def _meta_get(c,key):
    r=c.execute("SELECT value FROM meta WHERE key=?",(key,)).fetchone()
    return r[0] if r else None
def _meta_set(c,key,val):
    c.execute("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(key,str(val)))
def _tail_rows(path,offset):
    """Yield (row, new_offset) for complete lines after offset."""
    if not os.path.exists(path): return
    size=os.path.getsize(path)
    if size<offset: offset=size
    with open(path,"rb") as f:
        f.seek(offset)
        while True:
            line=f.readline()
            if not line or not line.endswith(b"\n"): break
            offset=f.tell()
            try: yield json.loads(line),offset
            except Exception: yield None,offset
def gaps_seed():
    c=db()
    # foci from people discussion tail
    off=int(_meta_get(c,"gaps_people_offset") or 0); scanned=0; foci={}
    for r,off in _tail_rows(os.path.join(ROOT,"data/people.jsonl"),off):
        scanned+=1
        if not r: continue
        for posts in (r.get("discussion") or {}).values():
            for p in posts:
                fo=p.get("focus") or {}
                if fo.get("id") and fo.get("kind") and fo["kind"]!="Scratchpad":
                    k=(fo["id"],fo["kind"])
                    foci[k]=[foci.get(k,[0,None,None])[0]+1,fo.get("translatedTitle"),p.get("focusUrl")]
    for (fid,kind),(n,title,url) in foci.items():
        c.execute("""INSERT INTO foci(focus_id,kind,title,url,seen_posts) VALUES(?,?,?,?,?)
          ON CONFLICT(focus_id,kind) DO UPDATE SET seen_posts=foci.seen_posts+excluded.seen_posts,
          title=COALESCE(excluded.title,foci.title),url=COALESCE(excluded.url,foci.url)""",(fid,kind,title,url,n))
    _meta_set(c,"gaps_people_offset",off); c.commit()
    # spin-off edges from crawled programs tail
    off=int(_meta_get(c,"gaps_programs_offset") or 0); pscanned=0; new_edges=0; origins={}
    for r,off in _tail_rows(os.path.join(ROOT,"data/programs.jsonl"),off):
        pscanned+=1
        if not r: continue
        prog=r.get("program") or {}; o=prog.get("originScratchpad") or {}
        ourl=o.get("url") or ""
        oid=ourl.rstrip("/").split("/")[-1] if ourl else None
        if oid and oid.isdigit() and r.get("id"):
            title=o.get("translatedTitle"); contest=1 if (title or "").lower().startswith("contest") else 0
            cur=c.execute("INSERT OR IGNORE INTO spinoff_edges VALUES(?,?,?,?)",(oid,str(r["id"]),title,contest))
            if cur.rowcount:
                new_edges+=1
                append_jsonl("spinoffs.jsonl",{"origin_id":oid,"origin_title":title,"origin_url":ourl,
                    "spinoff_id":str(r["id"]),"contest":bool(contest),"derived_from":"originScratchpad","crawled_at":time.time()})
            origins[oid]=(title,ourl)
    for oid,(title,ourl) in origins.items():
        c.execute("""INSERT INTO programs(id,title,url,sorts) VALUES(?,?,?,'ORIGIN')
          ON CONFLICT(id) DO UPDATE SET sorts=CASE WHEN instr(sorts,'ORIGIN')>0 THEN sorts ELSE sorts||',ORIGIN' END""",
          (oid,title,ourl))
    _meta_set(c,"gaps_programs_offset",off); c.commit()
    # one spin-off API probe per seed run (top origin); save full list if it works
    probe="skipped"
    row=c.execute("SELECT origin_id,count(*) n FROM spinoff_edges GROUP BY origin_id ORDER BY n DESC LIMIT 1").fetchone()
    if row:
        try:
            d=call("listTopProgramSpinoffs",{"pageInfo":{"itemsPerPage":100,"cursor":None},"from":{"id":row[0]},"sort":"TOP"})
            progs=((d.get("data") or {}).get("listTopProgramSpinoffs") or {}).get("programs")
            probe=f"ok {len(progs or [])} programs" if progs is not None else "empty"
            if progs:
                append_jsonl("spinoffs.jsonl",{"origin_id":row[0],"api_list":progs,"crawled_at":time.time()})
        except Exception as e: probe="error "+str(e)[:100]
    _meta_set(c,"spinoff_api_probe",probe); c.commit()
    tot=c.execute("SELECT kind,count(*),sum(done) FROM foci GROUP BY kind").fetchall()
    edges=c.execute("SELECT count(*),count(DISTINCT origin_id),sum(contest) FROM spinoff_edges").fetchone()
    c.close()
    print(f"gaps seed: people tail {scanned} rows -> foci {tot}; programs tail {pscanned} rows -> "
          f"+{new_edges} spinoff edges (total {edges[0]}, origins {edges[1]}, contest entries {edges[2]}); spinoff API probe: {probe}",flush=True)
def feedback_all_focus(fid,kind,ftype):
    out=[]; cursor=None
    while True:
        d=call("feedbackQuery",{"topicId":fid,"focusKind":kind,"cursor":cursor,"limit":100,"feedbackType":ftype,"currentSort":1})
        if d.get("errors"): raise RuntimeError(str(d["errors"])[:200])
        f=(d.get("data") or {}).get("feedback") or {}
        batch=f.get("feedback") or []; out.extend(batch); cursor=f.get("cursor")
        if f.get("isComplete") or not batch or not cursor: break
    return out
def feedback_answers(parent_key):
    d=call("FeedbackAnswers",{"parentKey":parent_key})
    if d.get("errors"): raise RuntimeError(str(d["errors"])[:200])
    return ((d.get("data") or {}).get("feedbackByKey") or {}).get("answers") or []
def crawl_focus(row):
    fid,kind,title,url=row
    try:
        comments=feedback_all_focus(fid,kind,"COMMENT")
        questions=feedback_all_focus(fid,kind,"QUESTION")
        ph=feedback_all_focus(fid,kind,"PROJECT_HELP_QUESTION") if kind=="Project" else []
        replies={}
        for post in comments+questions+ph:
            if post.get("replyCount"):
                try:
                    rr=[]; cur=None
                    while True:
                        d=call("getFeedbackRepliesPage",{"postKey":post["key"],"cursor":cur,"limit":100}).get("data",{}).get("feedbackRepliesPaginated") or {}
                        rr.extend(d.get("feedback") or []); cur=d.get("cursor")
                        if d.get("isComplete") or not d.get("feedback") or not cur: break
                    replies[post["key"]]=rr
                except Exception as e: replies[post["key"]]={"error":str(e)}
        for post in questions+ph:
            if (post.get("answerCount") or 0)>len(post.get("answers") or []):
                try: post["answers"]=feedback_answers(post["key"])
                except Exception as e: post["answers_error"]=str(e)[:200]
        append_jsonl("foci.jsonl",{"focus_id":fid,"kind":kind,"title":title,"url":url,"crawled_at":time.time(),
            "comments":comments,"questions":questions,"projecthelp":ph,"replies":replies})
        c=db(); kaids=set()
        for post in comments+questions+ph:
            if (post.get("author") or {}).get("kaid"): kaids.add((post["author"]["kaid"],post["author"].get("nickname")))
            for a in post.get("answers") or []:
                if (a.get("author") or {}).get("kaid"): kaids.add((a["author"]["kaid"],a["author"].get("nickname")))
        for v in replies.values():
            if isinstance(v,list):
                for r in v:
                    if (r.get("author") or {}).get("kaid"): kaids.add((r["author"]["kaid"],r["author"].get("nickname")))
        for k,n in kaids:
            c.execute("INSERT OR IGNORE INTO profiles(kaid,nickname) VALUES(?,?)",(k,n))
            _upsert_person(c,k,n,is_commenter=1,activity=0)
        nr=sum(len(v) for v in replies.values() if isinstance(v,list))
        c.execute("UPDATE foci SET done=1,comments=?,questions=?,projecthelp=?,replies=?,attempts=attempts+1,error=NULL WHERE focus_id=? AND kind=?",
                  (len(comments),len(questions),len(ph),nr,fid,kind)); c.commit(); c.close()
        return kind,fid,len(comments),len(questions),len(ph),nr
    except Exception as e:
        c=db(); c.execute("UPDATE foci SET attempts=attempts+1,error=? WHERE focus_id=? AND kind=?",(str(e)[:300],fid,kind)); c.commit(); c.close()
        return kind,fid,"ERR",str(e)[:120]
def crawl_foci(limit,workers=3):
    gaps_seed()
    c=db(); rows=c.execute("""SELECT focus_id,kind,title,url FROM foci WHERE done=0 AND attempts<5
        ORDER BY seen_posts DESC LIMIT ?""",(limit,)).fetchall(); c.close()
    print("crawling",len(rows),"foci (video/article/project/etc, most-seen first)",flush=True)
    with ThreadPoolExecutor(workers) as ex:
        for i,r in enumerate(ex.map(crawl_focus,rows),1): print(i,r,flush=True)
_SENSITIVE=("email","authEmails","birthMonthYear","underAgeGate","gaUserId","signupDataIfUnverified",
  "pendingEmailVerifications","schoolAffiliation","userDistrictInfos","region","lastLoginCountry")
def gaps_person(row):
    kaid,nickname=row
    try:
        ph={}
        for ftype in ("PROJECT_HELP_QUESTION","PROJECT_HELP_ANSWER"):
            out=[]; cursor=None
            while True:
                d=call("feedbackForAuthor",{"kaid":kaid,"feedbackType":ftype,"cursor":cursor,"limit":500,"sort":2})
                if d.get("errors"): raise RuntimeError(ftype+" "+str(d["errors"])[:200])
                f=(d.get("data") or {}).get("feedbackForAuthor") or {}
                out.extend(_trim_post(p) for p in (f.get("feedback") or [])); cursor=f.get("cursor")
                if f.get("isComplete") or not f.get("feedback") or not cursor: break
            ph[ftype]=out
        ph_answers={}
        for q in ph["PROJECT_HELP_QUESTION"]:
            try: ph_answers[q["key"]]=[_trim_post(a) for a in feedback_answers(q["key"])]
            except Exception as e: ph_answers[q["key"]]={"error":str(e)[:200]}
        ph["answers_by_question"]=ph_answers
        badges=((call("getPublicBadgesForProfiles",{"kaid":kaid}).get("data") or {}).get("user") or {}).get("profile",{}).get("badges")
        avatar=((call("avatarDataForProfile",{"kaid":kaid}).get("data") or {}).get("user") or {}).get("avatar")
        widgets=call("getProfileWidgets",{"kaid":kaid,"programsSort":"TOP"}).get("data")
        prof=((call("getFullUserProfile",{"kaid":kaid}).get("data") or {}).get("user")) or {}
        for k in _SENSITIVE: prof.pop(k,None)
        stats=((widgets or {}).get("userSummary") or {}).get("statistics")
        append_jsonl("gaps_people.jsonl",{"kaid":kaid,"nickname":nickname,"crawled_at":time.time(),
            "projecthelp":ph,"badges":badges,"avatar":avatar,"widgets":widgets,"profile":prof,
            "statistics":stats,"counts":{"ph_questions":len(ph["PROJECT_HELP_QUESTION"]),
            "ph_answers":sum(len(v) for v in ph_answers.values() if isinstance(v,list))+len(ph["PROJECT_HELP_ANSWER"]),"badges":len(badges or [])}})
        c=db(); c.execute("""INSERT INTO gaps_people(kaid,projecthelp_done,ph_questions,ph_answers,badges_done,badge_count,attempts,error,updated)
            VALUES(?,1,?,?,1,?,1,NULL,?) ON CONFLICT(kaid) DO UPDATE SET projecthelp_done=1,ph_questions=excluded.ph_questions,
            ph_answers=excluded.ph_answers,badges_done=1,badge_count=excluded.badge_count,attempts=gaps_people.attempts+1,error=NULL,updated=excluded.updated""",
            (kaid,len(ph["PROJECT_HELP_QUESTION"]),sum(len(v) for v in ph_answers.values() if isinstance(v,list))+len(ph["PROJECT_HELP_ANSWER"]),len(badges or []),time.time()))
        c.execute("UPDATE profiles SET done=1 WHERE kaid=?",(kaid,)); c.commit(); c.close()
        return kaid,len(ph["PROJECT_HELP_QUESTION"]),sum(len(v) for v in ph_answers.values() if isinstance(v,list)),len(badges or [])
    except Exception as e:
        c=db(); c.execute("""INSERT INTO gaps_people(kaid,attempts,error,updated) VALUES(?,1,?,?)
            ON CONFLICT(kaid) DO UPDATE SET attempts=gaps_people.attempts+1,error=excluded.error,updated=excluded.updated""",
            (kaid,str(e)[:300],time.time())); c.commit(); c.close()
        return kaid,"ERR",str(e)[:120]
def gaps_people(limit,workers=3):
    c=db()
    if not _meta_get(c,"badges_catalog_saved"):
        try:
            allb=(call("getAllBadgesFull",{}).get("data") or {}).get("allBadges") or []
            append_jsonl("badges_catalog.jsonl",{"crawled_at":time.time(),"badges":allb})
            _meta_set(c,"badges_catalog_saved",len(allb)); c.commit()
            print("badge catalog saved:",len(allb),flush=True)
        except Exception as e: print("badge catalog failed:",e,flush=True)
    rows=c.execute("""SELECT p.kaid,p.nickname FROM people p LEFT JOIN gaps_people g ON g.kaid=p.kaid
        WHERE g.kaid IS NULL OR (NOT (g.projecthelp_done AND g.badges_done) AND g.attempts<5)
        ORDER BY (p.programs_done AND p.discussion_done) DESC,p.is_author DESC,p.author_votes DESC,p.activity DESC LIMIT ?""",(limit,)).fetchall()
    c.close()
    print("gaps-people",len(rows),"(project-help + badges + avatar/widgets/profile)",flush=True)
    with ThreadPoolExecutor(workers) as ex:
        for i,r in enumerate(ex.map(gaps_person,rows),1): print(i,r,flush=True)
def enumerate_official(pages):
    """Official project spin-offs hotlist = project/contest entries universe."""
    c=db()
    for sort in ("TOP","HOT","RECENT"):
        key="OFFICIAL_"+sort
        row=c.execute("SELECT cursor,pages,complete FROM cursors WHERE sort=?",(key,)).fetchone()
        cursor,pdone,complete=row if row else (None,0,0)
        if complete: print(key,"complete"); continue
        for p in range(pages):
            d=call("hotlist",{"onlyOfficialProjectSpinoffs":True,"sort":sort,"pageInfo":{"itemsPerPage":100,"cursor":cursor}})
            lt=d["data"]["listTopPrograms"]; progs=lt["programs"]
            for pr in progs:
                c.execute("""INSERT INTO programs(id,title,author_kaid,author_nickname,votes,spinoffs,url,sorts,image_path)
                  VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET votes=excluded.votes,
                  image_path=COALESCE(excluded.image_path,programs.image_path),
                  sorts=CASE WHEN instr(sorts,'OFFICIAL')>0 THEN sorts ELSE sorts||',OFFICIAL' END""",
                  (pr["id"],pr.get("translatedTitle"),(pr.get("author") or {}).get("kaid"),pr.get("authorNickname"),
                   pr.get("sumVotesIncremented"),pr.get("displayableSpinoffCount"),pr.get("url"),"OFFICIAL",pr.get("imagePath")))
                if (pr.get("author") or {}).get("kaid"):
                    c.execute("INSERT OR IGNORE INTO profiles(kaid,nickname) VALUES(?,?)",(pr["author"]["kaid"],pr.get("authorNickname")))
            append_jsonl("official_spinoffs.jsonl",{"sort":sort,"page":pdone+1,"crawled_at":time.time(),"programs":progs})
            cursor=lt.get("cursor"); pdone+=1; complete=1 if lt.get("complete") or not progs else 0
            c.execute("INSERT INTO cursors VALUES(?,?,?,?) ON CONFLICT(sort) DO UPDATE SET cursor=excluded.cursor,pages=excluded.pages,complete=excluded.complete",(key,cursor,pdone,complete))
            c.commit(); print(key,"page",pdone,"+",len(progs),"complete",bool(complete),flush=True)
            if complete: break
    c.close()

def stats():
    c=db()
    for q in ["SELECT count(*) FROM programs","SELECT count(*) FROM programs WHERE done=1","SELECT coalesce(sum(comments),0),coalesce(sum(questions),0),coalesce(sum(replies),0) FROM programs WHERE done=1","SELECT count(*) FROM profiles","SELECT count(*) FROM profiles WHERE done=1","SELECT sort,pages,complete FROM cursors",
              "SELECT count(*),sum(is_author),sum(is_commenter),sum(programs_done AND discussion_done),coalesce(sum(programs_found),0),coalesce(sum(posts_found),0) FROM people",
              "SELECT count(*) FROM programs WHERE people_priority=1","SELECT count(*) FROM programs WHERE people_priority=1 AND done=1",
              "SELECT kind,count(*),sum(done),coalesce(sum(comments),0),coalesce(sum(questions),0),coalesce(sum(replies),0) FROM foci GROUP BY kind",
              "SELECT count(*),count(DISTINCT origin_id),sum(contest),count(DISTINCT CASE WHEN contest THEN origin_id END) FROM spinoff_edges",
              "SELECT count(*),sum(projecthelp_done),coalesce(sum(ph_questions),0),coalesce(sum(ph_answers),0),sum(badges_done),coalesce(sum(badge_count),0) FROM gaps_people"]:
        try: print(q,c.execute(q).fetchall())
        except Exception as e: print(q,"ERR",e)
if __name__=="__main__":
    ap=argparse.ArgumentParser(); ap.add_argument("cmd"); ap.add_argument("--sort",default="TOP"); ap.add_argument("--pages",type=int,default=10); ap.add_argument("--limit",type=int,default=100); ap.add_argument("--people-first",action="store_true")
    a=ap.parse_args()
    if a.cmd!="stats": acquire_lock()
    if a.cmd=="enumerate": enumerate_sort(a.sort,a.pages)
    elif a.cmd=="programs": crawl_programs(a.limit,people_first=a.people_first)
    elif a.cmd=="profiles": crawl_profiles(a.limit)
    elif a.cmd=="people-seed": seed_people()
    elif a.cmd=="people": expand_people(a.limit)
    elif a.cmd=="gaps-seed": gaps_seed()
    elif a.cmd=="foci": crawl_foci(a.limit)
    elif a.cmd=="gaps-people": gaps_people(a.limit)
    elif a.cmd=="official": enumerate_official(a.pages)
    elif a.cmd=="stats": stats()
