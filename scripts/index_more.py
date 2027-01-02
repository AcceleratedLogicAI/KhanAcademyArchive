#!/usr/bin/env python3
"""Comprehensive Khan indexing beyond hotlist/people/gaps (Mirza 2027-01-02
"index more stuff, make sure everything every bit is there").

Audit 2027-01-02 of safelist GraphQL surfaces vs archive:
COVERED elsewhere: programs (hotlist TOP/HOT/RECENT + author + official
spinoffs + origin queue), program discussion+replies, people (all programs +
all COMMENT/QUESTION/ANSWER/REPLY), profiles/bio, foci seen in people posts
(Video/Article/Talkthrough/Project/Interactive/YouTubeVideo discussion),
project-help attempt, spin-off edges derived from originScratchpad, contest
entries (contest origins + official spinoffs), badge catalog + per-person
badge attempt.
THIS script adds:
  catalog      coursesMenuQuery (all domains/courses) + contentTabTwoLevel
               per course -> EVERY learnable node (Video/Article/Project/
               Talkthrough/Interactive/Exercise/quiz/test) indexed in
               idx_nodes and queued into foci for discussion crawl, with
               youtubeId for videos. Computing courses first.
  galleries    hotlist(curationNodeId=...) per catalog topic/unit/lesson/
               course node -> gallery programs queued (sorts GALLERY).
               (hotlist userAuthoredContentTypes filter errors backend-side:
               no index; recorded in probes.)
  transcripts  TranscriptQuery + getOfficialClarifications for catalog
               videos -> data/transcripts.jsonl.
  search-seed  getIndexedContentSearchResults for programming terms ->
               foci queue (discovers content outside course trees).
  probes       records blocked/empty surfaces honestly: submitted stories
               (403/400 anon), team page (400), avatars (user:null anon),
               combined badges (user badges []), gallery domainById (null),
               userSpinoffsOfProgram (current-user only), content-type
               hotlist filter (backend no-index error).
NOT reachable anon: deleted/private, classroom programs (need classroom id/
membership), coach/student/district data (private), notifications, Khanmigo
threads (private), essays (private). Those are other people's private data,
not community archive material.
Resumable tables idx_courses/idx_nodes/idx_transcripts; same .crawl.lock.
Usage: index_more.py catalog --limit 20 | galleries --limit 50 --pages 5
       index_more.py transcripts --limit 100 | search-seed | probes | stats
"""
import argparse, json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import crawler as C

FOCI_KINDS = {"Video","Article","Project","Talkthrough","Interactive","Exercise","Challenge"}

def tables(c):
    c.executescript("""CREATE TABLE IF NOT EXISTS idx_courses(course_id TEXT PRIMARY KEY,slug TEXT,title TEXT,
      href TEXT,domain TEXT,done INT DEFAULT 0,nodes INT,attempts INT DEFAULT 0,error TEXT);
    CREATE TABLE IF NOT EXISTS idx_nodes(id TEXT,kind TEXT,title TEXT,slug TEXT,url TEXT,youtube_id TEXT,
      course_id TEXT,gallery_done INT DEFAULT 0,gallery_cursor TEXT,gallery_pages INT DEFAULT 0,
      gallery_programs INT DEFAULT 0,attempts INT DEFAULT 0,error TEXT,PRIMARY KEY(id,kind));
    CREATE TABLE IF NOT EXISTS idx_transcripts(video_id TEXT PRIMARY KEY,youtube_id TEXT,done INT DEFAULT 0,
      subtitles INT,clarifications INT,error TEXT);""")

def queue_focus(c, fid, kind, title, url):
    if fid and kind in FOCI_KINDS:
        c.execute("""INSERT INTO foci(focus_id,kind,title,url,seen_posts) VALUES(?,?,?,?,0)
          ON CONFLICT(focus_id,kind) DO UPDATE SET title=COALESCE(excluded.title,foci.title),
          url=COALESCE(excluded.url,foci.url)""", (fid, kind, title, url))

def walk(node, course_id, c, out):
    if isinstance(node, dict):
        kind = node.get("kind") or node.get("__typename")
        nid = node.get("contentId") or node.get("id")
        title = node.get("title") or node.get("translatedTitle")
        url = node.get("nodeUrl") or node.get("defaultUrlPath")
        if nid and kind and kind not in ("CourseMenuCategory","CourseMenuLink"):
            yt = node.get("youtubeId") or node.get("translatedYoutubeId")
            c.execute("""INSERT INTO idx_nodes(id,kind,title,slug,url,youtube_id,course_id)
              VALUES(?,?,?,?,?,?,?) ON CONFLICT(id,kind) DO UPDATE SET
              title=COALESCE(excluded.title,idx_nodes.title),url=COALESCE(excluded.url,idx_nodes.url),
              youtube_id=COALESCE(excluded.youtube_id,idx_nodes.youtube_id)""",
              (nid, kind, title, node.get("slug"), url, yt, course_id))
            queue_focus(c, nid, kind, title, url)
            if kind == "Video" and yt:
                c.execute("INSERT OR IGNORE INTO idx_transcripts(video_id,youtube_id) VALUES(?,?)", (nid, yt))
            out.append((nid, kind))
        for v in node.values():
            walk(v, course_id, c, out)
    elif isinstance(node, list):
        for v in node:
            walk(v, course_id, c, out)

def catalog(limit):
    c = C.db(); tables(c)
    if not C._meta_get(c, "catalog_menu_saved"):
        d = C.call("coursesMenuQuery", {"region": "US"})
        menu = (d.get("data") or {}).get("coursesMenu") or []
        C.append_jsonl("catalog.jsonl", {"kind": "courses_menu", "region": "US",
                                         "crawled_at": time.time(), "menu": menu})
        n = 0
        for cat in menu:
            for ch in cat.get("children") or []:
                if ch.get("courseId"):
                    # computing first: priority via domain sort at selection
                    c.execute("INSERT OR IGNORE INTO idx_courses VALUES(?,?,?,?,?,0,NULL,0,NULL)",
                              (ch["courseId"], ch.get("slug"), ch.get("translatedTitle"),
                               ch.get("href"), cat.get("translatedTitle")))
                    n += 1
        C._meta_set(c, "catalog_menu_saved", n); c.commit()
        print("catalog menu saved, courses queued:", n, flush=True)
    try: c.execute("ALTER TABLE idx_courses ADD COLUMN deep_done INT DEFAULT 0")
    except Exception: pass
    rows = c.execute("""SELECT course_id,slug,title,domain FROM idx_courses WHERE (done=0 OR COALESCE(deep_done,0)=0) AND attempts<8
        ORDER BY (domain LIKE '%Comput%') DESC, (slug LIKE '%program%') DESC, domain, slug LIMIT ?""",
        (limit,)).fetchall()
    print("catalog courses:", len(rows), flush=True)
    for course_id, slug, title, domain in rows:
        try:
            d = C.call("contentTabThreeLevelQuery",
                       {"courseId": course_id, "region": "US", "kaLocale": "en"})
            if d.get("errors"):
                raise RuntimeError(str(d["errors"])[:200])
            course = (d.get("data") or {}).get("courseById")
            out = []
            walk(course, course_id, c, out)
            C.append_jsonl("catalog.jsonl", {"kind": "course_tree", "course_id": course_id,
                "slug": slug, "title": title, "domain": domain, "crawled_at": time.time(),
                "node_count": len(out), "tree": course})
            c.execute("UPDATE idx_courses SET done=1,deep_done=1,nodes=?,attempts=attempts+1,error=NULL WHERE course_id=?",
                      (len(out), course_id)); c.commit()
            print(slug, len(out), "nodes", flush=True)
        except Exception as e:
            c.execute("UPDATE idx_courses SET attempts=attempts+1,error=? WHERE course_id=?",
                      (str(e)[:300], course_id)); c.commit()
            print(slug, "ERR", str(e)[:120], flush=True)
    c.close()

def galleries(limit, pages):
    c = C.db(); tables(c)
    rows = c.execute("""SELECT n.id,n.kind,n.title,n.gallery_cursor FROM idx_nodes n
        LEFT JOIN idx_courses co ON co.course_id=n.course_id
        WHERE n.gallery_done=0 AND n.attempts<5 AND n.kind IN ('Topic','Unit','Lesson','Course')
        ORDER BY (co.domain LIKE '%Comput%') DESC, (n.url LIKE '/computing/%') DESC,
        n.kind='Course' DESC, n.id LIMIT ?""", (limit,)).fetchall()
    print("galleries:", len(rows), "nodes x", pages, "pages", flush=True)
    for nid, kind, title, cursor in rows:
        total = 0
        try:
            for p in range(pages):
                d = C.call("hotlist", {"curationNodeId": nid, "onlyOfficialProjectSpinoffs": False,
                    "sort": "TOP", "pageInfo": {"itemsPerPage": 100, "cursor": cursor}})
                if d.get("errors"):
                    raise RuntimeError(str(d["errors"])[:200])
                lt = (d.get("data") or {}).get("listTopPrograms") or {}
                progs = lt.get("programs") or []
                for pr in progs:
                    c.execute("""INSERT INTO programs(id,title,author_kaid,author_nickname,votes,spinoffs,url,sorts,image_path)
                      VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET votes=excluded.votes,
                      image_path=COALESCE(excluded.image_path,programs.image_path),
                      sorts=CASE WHEN instr(sorts,'GALLERY')>0 THEN sorts ELSE sorts||',GALLERY' END""",
                      (pr["id"], pr.get("translatedTitle"), (pr.get("author") or {}).get("kaid"),
                       pr.get("authorNickname"), pr.get("sumVotesIncremented"),
                       pr.get("displayableSpinoffCount"), pr.get("url"), "GALLERY", pr.get("imagePath")))
                    if (pr.get("author") or {}).get("kaid"):
                        c.execute("INSERT OR IGNORE INTO profiles(kaid,nickname) VALUES(?,?)",
                                  (pr["author"]["kaid"], pr.get("authorNickname")))
                total += len(progs); cursor = lt.get("cursor")
                done = 1 if lt.get("complete") or not progs or not cursor else 0
                c.execute("""UPDATE idx_nodes SET gallery_cursor=?,gallery_pages=gallery_pages+1,
                    gallery_programs=gallery_programs+?,gallery_done=? WHERE id=? AND kind=?""",
                          (cursor, len(progs), done, nid, kind)); c.commit()
                if done:
                    break
            c.execute("UPDATE idx_nodes SET attempts=attempts+1,error=NULL WHERE id=? AND kind=?", (nid, kind))
            c.commit(); print(kind, nid, title, "+", total, flush=True)
        except Exception as e:
            c.execute("UPDATE idx_nodes SET attempts=attempts+1,error=? WHERE id=? AND kind=?",
                      (str(e)[:300], nid, kind)); c.commit()
            print(kind, nid, "ERR", str(e)[:120], flush=True)
    c.close()

def transcripts(limit):
    c = C.db(); tables(c)
    rows = c.execute("SELECT video_id,youtube_id FROM idx_transcripts WHERE done=0 LIMIT ?",
                     (limit,)).fetchall()
    print("transcripts:", len(rows), flush=True)
    for vid, yt in rows:
        try:
            d = C.call("TranscriptQuery", {"videoId": vid})
            v = (d.get("data") or {}).get("videoById") or {}
            clar = []
            if yt:
                try:
                    cd = C.call("getOfficialClarifications", {"youtubeId": yt})
                    clar = (cd.get("data") or {}).get("officialClarifications") or []
                except Exception as e:
                    clar = [{"error": str(e)[:120]}]
            subs = v.get("subtitles") or []
            C.append_jsonl("transcripts.jsonl", {"video_id": vid, "youtube_id": yt,
                "title": v.get("title"), "crawled_at": time.time(),
                "augmented_transcript": v.get("augmentedTranscript"),
                "subtitles": subs, "official_clarifications": clar})
            c.execute("UPDATE idx_transcripts SET done=1,subtitles=?,clarifications=?,error=NULL WHERE video_id=?",
                      (len(subs), len(clar), vid)); c.commit()
            print(vid, len(subs), "subs", len(clar), "clarifications", flush=True)
        except Exception as e:
            c.execute("UPDATE idx_transcripts SET error=? WHERE video_id=?", (str(e)[:300], vid))
            c.commit(); print(vid, "ERR", str(e)[:120], flush=True)
    c.close()

TERMS = ["programming", "javascript", "python", "processing", "html css", "sql",
         "computer science", "algorithms", "game programming", "animation",
         "web development", "data structures", "cryptography", "robotics"]

def search_seed():
    c = C.db(); tables(c)
    total = 0
    for term in TERMS:
        for page in range(3):
            try:
                d = C.call("getIndexedContentSearchResults",
                           {"query": term, "contentKinds": ["Video","Article","Project","Talkthrough","Interactive"],
                            "pageNum": page, "numResults": 50})
                results = ((d.get("data") or {}).get("searchPage") or {}).get("results") or []
            except Exception as e:
                print(term, page, "ERR", str(e)[:100], flush=True); break
            C.append_jsonl("search_seed.jsonl", {"term": term, "page": page,
                                                 "crawled_at": time.time(), "results": results})
            for r in results:
                lc = r.get("learnableContent") or {}
                fid, kind = r.get("contentId") or lc.get("id"), r.get("kind") or lc.get("contentKind")
                queue_focus(c, fid, kind, lc.get("translatedTitle"), lc.get("defaultUrlPath"))
                total += 1
            c.commit(); print(term, page, len(results), flush=True)
            if len(results) < 50:
                break
    c.close(); print("search-seed results queued:", total, flush=True)

def probes():
    c = C.db(); tables(c)
    kaid_row = c.execute("SELECT kaid FROM people ORDER BY activity DESC LIMIT 1").fetchone()
    tests = [("getRecentlySubmittedStories", {}),
             ("getAllSubmittedStories", {"cursor": "", "sort": "TOP"}),
             ("getTeamPage", {"name": "TEAM"}),
             ("GetAvatars", {}),
             ("programsGalleryGetDomain", {"id": "computer-programming"}),
             ("hotlist_content_type_filter", None),
             ("getCombinedBadges", {"kaid": kaid_row[0] if kaid_row else None,
                                    "spotlightBadgeSlug": "black-hole-badge"})]
    for op, variables in tests:
        try:
            if op == "hotlist_content_type_filter":
                d = C.call("hotlist", {"onlyOfficialProjectSpinoffs": False, "sort": "TOP",
                    "pageInfo": {"itemsPerPage": 2, "cursor": None},
                    "userAuthoredContentTypes": ["PYTHON"]})
            else:
                d = C.call(op, variables)
            data = d.get("data") or {}
            summary = {k: (len(v) if isinstance(v, list) else
                           (sorted(v.keys())[:8] if isinstance(v, dict) else v))
                       for k, v in data.items()}
            if op == "getCombinedBadges":
                u = data.get("user") or {}
                summary["user_badges"] = len(u.get("badges") or [])
            result = {"op": op, "ok": True, "errors": d.get("errors"), "summary": summary}
        except Exception as e:
            result = {"op": op, "ok": False, "error": str(e)[:200]}
        C.append_jsonl("probes.jsonl", {"crawled_at": time.time(), **result})
        print(result, flush=True)
    c.close()

def stats():
    c = C.db(); tables(c)
    for q in ["SELECT count(*),sum(done),coalesce(sum(nodes),0) FROM idx_courses",
              "SELECT kind,count(*),sum(gallery_done),coalesce(sum(gallery_programs),0) FROM idx_nodes GROUP BY kind",
              "SELECT count(*),sum(done),coalesce(sum(subtitles),0),coalesce(sum(clarifications),0) FROM idx_transcripts",
              "SELECT kind,count(*),sum(done) FROM foci GROUP BY kind",
              "SELECT count(*) FROM programs WHERE instr(sorts,'GALLERY')>0"]:
        try: print(q, c.execute(q).fetchall())
        except Exception as e: print(q, "ERR", e)
    c.close()

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("cmd")
    ap.add_argument("--limit", type=int, default=20); ap.add_argument("--pages", type=int, default=5)
    a = ap.parse_args()
    if a.cmd != "stats":
        C.acquire_lock()
    {"catalog": lambda: catalog(a.limit),
     "galleries": lambda: galleries(a.limit, a.pages),
     "transcripts": lambda: transcripts(a.limit),
     "search-seed": search_seed, "probes": probes, "stats": stats}[a.cmd]()
