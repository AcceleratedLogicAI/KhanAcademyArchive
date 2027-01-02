# KhanAcademyArchive

Preserving Khan Academy's computer-programming community forever: every program we can reach, its code, votes, spin-offs, full discussion (comments, questions, answers, replies — timestamps, votes, author profile links), and author profiles — before social features shut down (read-only **Jan 6, 2027**, discussions deleted **Feb 24, 2027**). Programs/profile links survive on KA; comments do not. That's why this exists.

## Browse it
`site/index.html` — GitHub Pages static site, KA-style UI: hotlist (TOP/HOT/RECENT), search, program pages (code + run iframe + votes + full discussion), profile pages (bio/points/programs). Data loaded client-side from `site/data/index.json` + JSONL shards in `data/`.

## Scope — honest math
- Khan Academy has **~14 million scratchpads** (KA engineering blog). Literally every program+comment at a respectful ~3 req/s is **years** of crawling and terabytes — impossible before Feb 24, 2027, and beyond GitHub repo limits.
- So: **comments-first priority**. Enumerate TOP → HOT → RECENT (100/page, cursor pagination), crawl full discussion for highest-vote programs first (where the community actually is), then work down. Every shard pushed is permanent; crawler is resumable (`state.sqlite3` cursors/done flags) so it keeps grinding.
- **People expansion** (2027-01-02): everyone who made or commented on a crawled program enters a resumable people queue (authors by votes first, then commenters by activity — 29,574 people at first seed: 2,100 authors, 29,573 commenters). Each expanded person gets ALL their programs enumerated and queued for full crawl (`people_priority`, crawled via `programs --people-first`) and ALL their discussion activity (comments/questions/answers/replies) saved to `data/people-*.jsonl.gz.b64` shards (base64 gzip JSONL — push connector is UTF-8 only — append-only so each run pushes only new shards; readers dedupe by kaid, latest wins). This is one expansion level from the crawled set, re-seeded each run as new programs crawl; it grinds 40 people per 2-hour run, so the long tail takes a long time — priority order means the most active community members are preserved first.
- **Gaps expansion** (2027-01-02): project-help questions + nested answers (author feed returns null for the answer type; answers fetched per question via FeedbackAnswers), public badges + full badge catalog + avatar/widgets/sanitized profile per person, video/article/talkthrough/project/interactive discussions (foci seeded from people posts + catalog, most-seen first), spin-off lists derived from each crawled program's origin (the spin-off listing query 400s on KA's backend for every origin shape tried; a probe runs each seed), contest entries (spin-offs of "Contest:" origins + official-project-spinoffs hotlist enumeration). Shards: `data/gaps-*.jsonl.gz.b64`. Deleted/private content is unreachable via the public API and cannot be saved.
- Also archived separately: TMH's complete presence in `TMHKhanAcademyArchive` (3,447 posts, 634 own programs, 1,067 commented programs).

## Crawler
```
python3 scripts/crawler.py enumerate --sort TOP --pages 100
python3 scripts/crawler.py enumerate --sort HOT --pages 100
python3 scripts/crawler.py enumerate --sort RECENT --pages 100
python3 scripts/crawler.py programs --limit 300   # votes desc: code+comments+questions+replies
python3 scripts/crawler.py people --limit 40      # expand authors/commenters: all their programs + discussion
python3 scripts/crawler.py programs --limit 100 --people-first
python3 scripts/crawler.py profiles --limit 500
python3 scripts/build_index.py
python3 scripts/split_shards.py
python3 scripts/crawler.py foci --limit 3         # video/article/project discussions (20 posts/page cap)
python3 scripts/crawler.py gaps-people --limit 40 # project-help + badges/avatar/widgets/profile
python3 scripts/crawler.py official --pages 5     # official project/contest entries
python3 scripts/split_people.py                   # after split_shards
python3 scripts/split_gaps.py                     # after split_people
python3 scripts/crawler.py stats
```
Public KA GraphQL safelisted queries (`safelist-queries.json`, via bhavjitChauhan/khan-api safelist mirror), no login, rate-limited (KA_RATE env, default 3 req/s), exponential backoff on 429/5xx.

## Frontend capture
`frontend/` — attempted capture of KA public frontend HTML/CSS/JS for hotlist/program/profile/discussion. KA serves a bot-challenge shell to non-browser clients (see `frontend/manifest.json`), so real bundles weren't capturable this way; site UI is an original KA-style recreation. Browser-based capture can fill `frontend/` later.

## Limits
- Deleted/private programs and parent-post text for some reply threads aren't returned by public API.
- Spin-off listing query errors on KA backend; spin-off counts preserved.
- Not affiliated with Khan Academy. Preservation of public community content.
