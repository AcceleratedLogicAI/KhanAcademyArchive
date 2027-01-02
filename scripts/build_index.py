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
counts={"programs_indexed":len(progs),"programs_crawled":sum(p["done"] for p in progs),"comments":sum((p["comments"] or 0) for p in progs if p["done"]),"questions":sum((p["questions"] or 0) for p in progs if p["done"]),"replies":sum((p["replies"] or 0) for p in progs if p["done"]),"profiles":len(profs)}
try:
    q=c.execute("""SELECT count(*),sum(is_author),sum(is_commenter),sum(programs_done AND discussion_done),
        coalesce(sum(programs_found),0),coalesce(sum(posts_found),0) FROM people""").fetchone()
    counts.update({"people_known":q[0],"people_authors":q[1],"people_commenters":q[2],
        "people_expanded":q[3],"people_programs_found":q[4],"people_posts_found":q[5]})
except Exception: pass
try:
    q=c.execute("SELECT count(*),sum(done),coalesce(sum(comments),0),coalesce(sum(questions),0),coalesce(sum(replies),0) FROM foci").fetchone()
    counts.update({"foci_known":q[0],"foci_crawled":q[1],"foci_comments":q[2],"foci_questions":q[3],"foci_replies":q[4]})
    q=c.execute("SELECT count(*),count(DISTINCT origin_id),coalesce(sum(contest),0) FROM spinoff_edges").fetchone()
    counts.update({"spinoff_edges":q[0],"spinoff_origins":q[1],"contest_entries":q[2]})
    q=c.execute("SELECT count(*),coalesce(sum(ph_questions),0),coalesce(sum(ph_answers),0),coalesce(sum(badge_count),0) FROM gaps_people").fetchone()
    counts.update({"gaps_people_done":q[0],"projecthelp_questions_found":q[1],"projecthelp_answers_found":q[2],"badges_found":q[3]})
    counts["official_spinoffs_indexed"]=c.execute("SELECT count(*) FROM programs WHERE instr(sorts,'OFFICIAL')>0").fetchone()[0]
except Exception: pass
idx={"generated_at":datetime.datetime.now(datetime.timezone.utc).isoformat(),"programs":progs,"profiles":profs,"counts":counts}
os.makedirs(os.path.join(ROOT,"site/data"),exist_ok=True)
json.dump(idx,open(os.path.join(ROOT,"site/data/index.json"),"w"))
json.dump(idx["counts"],open(os.path.join(ROOT,"manifest.json"),"w"),indent=1)
print(idx["counts"])
