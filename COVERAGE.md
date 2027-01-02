# Khan Academy archive coverage audit (2027-01-02)

Mirza: "index more stuff as well, make sure everything every bit is there."
Audited all 1,025 safelist GraphQL operations against archive phases.

| Surface | Status | How |
|---|---|---|
| Programs (code, votes, spin-off count, thumbnail, type) | ✅ queued/crawling | hotlist TOP/HOT/RECENT votes-desc, author programs (people), official spin-offs, origin queue, **per-topic galleries (new)** |
| Program discussion: comments/questions/answers/replies, timestamps, votes, authors | ✅ | feedbackQuery + replies per crawled program |
| People: all programs + all discussion activity | ✅ expanding 80/run | projectsAuthoredByUser + feedbackForAuthor C/Q/A/R |
| Profiles: bio, points, joined, avatar, widgets, statistics | ✅ | getFullUserProfile + gaps-people |
| Video/Article/Talkthrough/Project/Interactive discussion | ✅ expanding | foci seeded from people posts **+ full course catalog (new)** |
| Exercises discussion | ✅ queued (new) | catalog nodes queued into foci |
| Courses/domains/units/lessons tree | ✅ indexing (new) | coursesMenuQuery + contentTabTwoLevel, computing first |
| Per-topic program galleries | ✅ indexing (new) | hotlist(curationNodeId) per catalog node |
| Video transcripts/subtitles + official clarifications | ✅ indexing (new) | TranscriptQuery + getOfficialClarifications |
| Search-discovered content | ✅ seeded (new) | getIndexedContentSearchResults, 14 programming terms |
| Spin-off lists | ⚠️ derived | listTopProgramSpinoffs API 400s; edges derived from originScratchpad, origins queued |
| Contest entries | ⚠️ derived | contest-origin spin-offs + official-project-spinoffs hotlist |
| Project-help Q/A | ⚠️ API empty | feedbackForAuthor/feedbackQuery return null/empty despite statistics counts; attempted + counts recorded per person/focus |
| Badges per person | ⚠️ API empty | getPublicBadgesForProfiles + getCombinedBadges return empty/null anon; badge catalog (1,785) saved, attempts recorded |
| Submitted stories | ❌ blocked anon | 403/400 |
| Team page | ❌ blocked anon | 400 |
| Avatar catalog | ❌ anon user:null | per-person avatar still saved via gaps-people |
| Hotlist by content type (Python/HTML/…) | ❌ backend error | no matching index; galleries + author enumeration cover discovery instead |
| Deleted/private programs & posts | ❌ unreachable | public API does not return them |
| Classroom programs, coach/student/district, notifications, Khanmigo, essays | ❌ private | other people's private data, not community archive material; needs membership/login |

Priority remains comments-first before Feb 24, 2027 deletion; catalog/galleries
mainly widen *discovery* so nothing with attention is missed.
