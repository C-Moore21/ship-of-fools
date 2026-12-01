# Ship of Fools — Claude Context

Private Grateful Dead live concert browser for Camden + 3 friends (jmac, caleb, zack). Flask + MongoDB Atlas M0 + Render free tier.

**Two UIs coexist:**
- **Classic** — vanilla-JS single-file frontend at `templates/index.html` (~6000 lines). The historic UI. No build step.
- **Beta** — React + TypeScript + Tailwind app at `beta/`. Built with Vite, output committed to `static/beta/`. Served by Flask at `/beta`. Toggle from either UI: classic header has `🧪 Try Beta`; beta header has `← Classic`. Both share the same Flask backend and MongoDB.

## Key constraints
- MongoDB Atlas M0: 512MB, max 3 indexes per collection (incl `_id`)
- Render free tier: 30s Gunicorn worker timeout — never make synchronous Archive.org calls on request threads for slow endpoints (use MongoDB cache + background threads)
- Archive.org public API, no key: `https://archive.org/advancedsearch.php` + `https://archive.org/metadata/{id}`
- Collection constant: `COLLECTION = "GratefulDead"`
- Render doesn't run Node — beta bundle must be pre-built locally and committed to `static/beta/`
- Lounge membership allowlist: `camden, jmac, caleb, zack` (case-insensitive). Not `zac`.
- Lounge reaction allowlist: `👍 ❤️ 👎 😭` — server-enforced

## Caching pattern
Three-tier: LRU in-memory (`_LRUCache`, 500 entries, 5min TTL) → MongoDB → live fetch.
Bump `_OBS_QUERY_VERSION` in `app.py` to force re-scrape of Observatory data.
gzip middleware (`@app.after_request`) compresses JSON/text ≥1KB.

## Cache seeding (seed from local — Archive.org from Render is slow, not blocked)

> **Measured 2026-12-01, correcting a long-standing note here.** Archive.org *is*
> reachable from Render: a cold `/api/sources/<id>/tracks` on a never-touched show
> completed in **4.83s** and warmed `tracks_cache`. The per-request fallback paths do
> work — they are just slow enough to feel broken, and risky against the 30s worker
> timeout under concurrency. Seeding is still the right answer; "it 502s on Render" is
> not why. Re-check before relying on either behaviour; it may be rate-limited rather
> than flatly blocked.
Run these scripts from a developer machine; they write directly to MongoDB Atlas:
- `seed_cache.py` — `shows_year_cache` (31 years) + `today_cache` (365 days)
- `seed_observatory.py` — `observatory_cache` (heatmap + scatter for 50 songs)
- `seed_setlists.py` — `setlist_cache` (every show's tracklist with position) **and**
  `tracks_cache` for the source the server ranks first, which is what makes
  `/api/shows/<date>?include=tracks` hit. Both come from one crawl — this script already
  fetches the exact metadata needed. `--no-tracks` to skip the second cache.
- `seed_releases.py` — `releases_cache` (deaddisc.com official releases)

`tracks_cache` coverage is the thing to watch: sampling 40 shows across eight years found
only ~25% serving a bundled tracklist, because the cache only ever holds what someone has
actually played out of 2,068 shows. Both UIs share it (keyed by archive identifier), so
this is not one UI ignoring the other's cache — it is mostly empty for both.

Re-run monthly to pick up new Archive.org uploads. `setlist_cache` is permanent but
`tracks_cache` carries a 30-day TTL, so `seed_setlists.py` skips a date only when *both*
are satisfied — a monthly re-run therefore tops up tracks without re-crawling setlists. Render serves only from MongoDB — no background Archive.org workers on Render (they always failed). Per-request fallback paths still exist for cache misses; they'll just 502 on Render.

**Cache version keys** — bump the suffix when the response shape changes so old entries invalidate (e.g. `shows-v2:` — see `shows_year_cache` handling).

## MongoDB collections
- `users`, `listens`, `ratings` (per-track), `show_ratings` (per-show), `notes`, `sessions`
- `chat_messages` — Lounge; docs have `bumped_at` for reaction/reply polling
- `observatory_cache` — song scatter + heatmap data (indexed on `song_id` unique)
- `shows_map_cache` — geocoded show list (single doc `_id="shows_map"`)
- `setlist_cache` — `{song, date, position, source_id}` for gap/debut/drought/rarity computation
- `releases_cache` — `_id=show_date`, list of official releases (Dick's Picks, Dave's Picks, etc.)
- `_segue_col` — normalized song-pair segue tracking

## Key API endpoints
- `/api/years`, `/api/years/<year>/shows` — enriched with community_listens/avg/count + Archive.org avg_rating/num_reviews (best-per-date, weighted by log reviews)
- `/api/shows/<date>` — one-shot detail (venue + weather + community stats + sources).
  `?include=tracks` also folds in the top-ranked source's cached tracklist as
  `{best_source_id, tracks}`, which makes opening a show **one** round trip instead of two
  (tracks otherwise can't be requested until sources names a source). Cache-only: on a
  miss the keys are simply absent and the client falls back to `/api/sources/<id>/tracks`.
  Never make it fall through to Archive.org — this is the most-clicked endpoint.
- `/api/shows/<date>/sources` — per-source list (source_type, archive_rating, archive_reviews)
- `/api/sources/<id>/tracks` — sets + tracks + taper/transferer/lineage
- `/api/shows/<date>/setlist-stats` (POST) — per-song gap/is_debut/drought_rank/total plays; keyed by normalized song title, `raw` field maps back
- `/api/shows/<date>/weather`
- `/api/show-ratings/community?show_id=` — {avg, count} community ratings
- `/api/today` — today-in-history list, scored by rating × log(reviews) × source-type
- `/api/search?q=` — returns `{shows, songs, venues}`. `?legacy=1` for bare Show[]
- `/api/releases/all`, `/api/tours`, `/api/tours/<id>/progress`
- `/api/listens/history`, `/api/listens/stats`
- `/api/chat/lounge/*` — access, messages, send, react, mark-read, unread
- `/api/auth/me`, `/login`, `/register`, `/logout`

## Observatory (`/api/observatory`, `/api/observatory/heatmap`)
- `_OBS_SONGS`: ~50 songs with `{id, label}` — id is lowercase search key
- Heatmap: search-only, year-bucket avg ratings, all songs, fast
- Scatter: per-recording metadata fetch via `ThreadPoolExecutor(max_workers=8)`, improv-heavy songs only
- Classic frontend: `renderHeatmap()` → default; click song → `renderObservatory(songId)` scatter drill-down
- Beta: `beta/src/observatory/` — Heatmap + Scatter + CrowsNest (canvas map) + ObservatoryModal with tabs

## Crow's Nest map (`/api/shows/map`, `/api/map/us-states`)
- Coverage string parsing: `_coords_for_coverage()` tries every comma segment (venue name comes first)
- State outlines: GeoJSON fetched from PublicaMundi via Flask proxy, rendered as canvas paths
- Scrubber: indexes over all show dates array; mode=year/month/day changes granularity

## Classic frontend (`templates/index.html`)
- Single file ~6000 lines: CSS → HTML → JS
- Three-column layout: years | shows | track panel
- Mobile: stacked panels, `mob-active` class, back buttons, 22px stars
- Observatory modal: inner tabs `obs-tab-heatmap/crows-nest/mystats`
- `tourRunGoTo(date)` — navigates main UI to a show by date
- Audio state machine: `_pbTracks`, `_pbTrackIdx`, `_pbShowDate`, `_pbSourceId` (playback context — separate from view context so browsing doesn't hijack playback), `playTrack`, `onEnded`, `_finalizeCrossfade`, `_userVol()` helper (never hardcode audio.volume = 1), `snapToPlayingShow`, `tripMaybeAdvancePlayingShow`
- AirPlay-safe: never `.load()` when casting, MediaSession metadata before `play()`, single AVPlayer only, gapless handoff via preload element swap
- Trip Mode: auto-advance across tour-run shows, cap 3 shows, re-resolves for playing show if user browsed away
- Lounge: `_LOUNGE_MEMBERS`, `_LOUNGE_REACTIONS`, `_fmtLoungeTs`, `_loungeRenderText`, `loungePollNew` (4s open / 30s unread), drag-to-resize with `localStorage.sof_lounge_size`, mentions autocomplete, reply-with-flash

## Beta frontend (`beta/`)
Vite + React 18 + TS + Tailwind. Built to `static/beta/`. Flask reads `.vite/manifest.json` to find hashed entry files.

**Local dev:**
```
python app.py                    # :5000
cd beta && npm install && npm run dev  # :5173, proxies /api → :5000
```
Vite scripts must call `vite` directly (not `npx vite`) — PowerShell non-interactive shells don't have npx on PATH. Full path to npm on Windows: `C:\Program Files\nodejs\npm.cmd`. PowerShell may need `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.

**Build for Render (no Node on Render):**
```
cd beta && npm run build         # outputs to ../static/beta/
git add beta/ static/beta/       # commit source + bundle
```

**Directory layout:**
- `beta/src/pages/Browse.tsx` — top-level composition (3-column layout, tabs, modals mounted here)
- `beta/src/components/` — AppHeader, YearRail, ShowList, ShowDetail, Setlist, PlayerBar (unused — see audio/), Visualizer, Badges, Stealie
- `beta/src/audio/` — listens.ts (reports playback to `/api/listens`; without it History,
  Stats, Leaderboard, the replay ticks and `now-spinning` are all permanently empty — mounted
  once from Browse via `initListenRecorder`, told who is logged in via `setListenUser`),
  engine.ts (2× `<audio>`, MediaSession, AirPlay-safe, gapless, Trip Mode), useSofAudio (structural), useSofAudioTime (time-only — only PlayerBar subscribes), PlayerBar, ResumePrompt, TripMode
- `beta/src/lounge/` — full-parity chat (reactions, replies, mentions, resize, timestamps, links + gd-date jumps)
- `beta/src/auth-and-social/` — useAuth, LoginModal, RatingStars (half-star), NoteEditor, useShowRating, useShowNote, useTrackRatings, NowSpinning (header chip, 30s poll)
- `beta/src/observatory/` — Heatmap, Scatter, CrowsNest (canvas), ObservatoryModal
- `beta/src/search/` — SearchPalette (⌘K / `/`)
- `beta/src/modals/` — TodayInHistoryModal, BlindTestModal, TripBanner
- `beta/src/sections/` — RatedPanel, StatsPanel, HistoryPanel, LeaderboardPanel (tabs in Browse)
- `beta/src/tours/` — ToursModal (⟳ launcher)
- `beta/src/api/` — client (typed fetch wrappers) + adapters (raw API → UI types)
- `beta/src/hooks/useSofData.ts` — data hooks + module-level Promise caches + `prefetchShow`/`prefetchShowsForYear` (hover prefetches)
- `beta/src/types/archive.ts` — Show/Track/YearEntry types

**Beta patterns:**
- Every heavy component is `React.memo`'d (YearRail, ShowList, ShowDetail, Setlist, TrackRow, AppHeader, RatingStars)
- All callbacks Browse passes to children are `useCallback`'d
- Time-only subscription (`useSofAudioTime`) prevents 4Hz timeupdate re-renders on non-PlayerBar components
- Modals + section panels are `React.lazy`; first-paint bundle stays small
- Hover prefetch on year rows + show rows
- Module-level Promise caches dedupe requests; `useShowRating` / `useShowNote` do write-back on save
- `useAsync` scopes `data` to the key it was fetched for (`dataKey`). Returning the previous
  key's data during the next key's fetch meant a year click swapped the heading instantly
  while the rows below stayed the old year's for the whole request. Never relax this.
- `useAsync` takes a `publish` callback so a hook can paint an incomplete result early.
  `useShow` uses it to render the setlist before setlist-stats resolves — those badges are
  decoration on rows that are already correct, and awaiting them held the whole detail pane
  off screen for a round trip.
- `cachedSources` derives from `cachedShowDetail`, so `useSources` (the source dropdown)
  and `useShow` share one request. Opening a show is 2 requests total: the one-shot detail,
  plus the non-blocking setlist-stats POST. Don't reintroduce a separate `/sources` fetch.
- `pickBestSource` follows the server's `recommended` flag (composite of rating, review
  count and source type). Do **not** re-sort by `archive_rating` alone — that put a
  5.0-with-one-review above a 4.79-with-297, and disagreeing with the server's ranking also
  throws away the tracklist `?include=tracks` already bundled.

**Adapter conventions:**
- `adaptShallowShow` — Archive.org public rating takes priority; community (4-friend) rating is fallback. Local friend rating still lives in ShowDetail's `RatingStars` widget.
- `normalizeSetName` — matches "Set 1"/"Set I"/"Encore" as whole words. Falls back to disc order when album tag is just a show title (was matching `e\b` in "live" before, buggy).
- `applySetlistStats` — merges `/api/shows/<date>/setlist-stats` response onto tracks (rarity from total plays, gap label from is_debut / drought_rank / gap_before)
- `splitByBreakMarkers` — heuristic set-splitter for single-album shows: short (<60s) "Tuning"/"Crowd" tracks that aren't first are set-break markers
- `shortenIdentifier` — source label parser prefers alphabetic taper tokens over numeric versions

**Resume-on-load** — engine writes `localStorage.sof_resume` (v:1 schema, 500ms debounce) with `{show, source, trackCount, trackIdx, elapsed}`. `ResumePrompt` mounts floating bottom-left; not auto-resumed.

## Style conventions
- CSS vars (classic): `--bg`, `--surface`, `--surface2`, `--border`, `--text`, `--muted`, `--accent` (#e8332a red), `--accent2` (#1a4bbf blue), `--white`
- Tailwind palette (beta): mirrors classic — `bg`, `surface`, `surface2`, `line`, `ink`, `muted`, `chalk`, `accent` (#e8332a), `royal` (#1a4bbf), `royal-bright`, `gold` (#8f7a3d — dimmed at user request), `moss`, `violet`, `amber`
- Fonts: Playfair Display (headings), Space Mono (body/mono) — loaded via preconnect + swap in `beta/index.html` and `templates/beta.html`
- Classic: `escapeHTML(str)` always used for user/external content in innerHTML
- Beta: no innerHTML — token-based text rendering in lounge (utils.ts `tokenizeText`), auto-linkifies URLs + gd-date/ISO refs

## Click-latency bench (`beta/bench/`)
Playwright harness measuring click→paint for eight real interactions. `cd beta && npm run
bench && npm run bench:compare`. Full detail in `beta/bench/README.md`; the hypothesis log
and every rejected idea live in `beta/bench/JOURNAL.md`. `/perf-loop` runs one
measure→fix→verify→keep-or-revert iteration.

- Metric is `overall.meanSettle` — mean of per-scenario **median** over 15 reps, in replay
  mode (recorded fixtures at a fixed 250ms). Median not p75, because p75 of 7 samples
  disagreed with itself by 100% between runs of an identical build.
- `compare.mjs` only calls a delta real if it clears both 8% and 5ms, and prints IQR so a
  bimodal result is visible instead of averaged away.
- Fixtures record from any origin (`--api-origin=https://ship-of-fools.onrender.com`), so
  the bench needs no local Flask and no Atlas credentials.
- `synth-oneshot.mjs` builds fixtures for endpoint shapes not deployed yet, from real
  production payloads. They carry `synthesized: true` and record mode refuses to overwrite
  them — otherwise a record pass silently reverts the bench to measuring the old path.
- Every scenario needs a real completion predicate. Clicking a show repaints the row
  highlight in ~10ms then goes quiet for most of a second; quiet-DOM alone reported 14ms
  for an 862ms interaction.

## Perf notes (beta)
- First-paint bundle ~30KB gzip (index) + 43KB (react-vendor) + 5KB (lucide). Lazy chunks defer Observatory (~8KB gz), Search (~3KB gz), section panels (~1.5KB gz each), modals.
- Backend gzip middleware active — 4–8× smaller JSON on the wire.
- Show list hover triggers `prefetchShow(date)` (the one-shot detail, incl. tracks); year hover triggers `prefetchShowsForYear`.
- Set-list rows are memoized as `TrackRow`; only 2 rows re-render on trackchange (not 25+).
- No `backdrop-blur` anywhere — it's compositor-thrash on scroll.
- The PlayerBar visualizer is a **synthetic** rAF meter on purpose. A real analyser needs an
  AudioContext `MediaElementSource`, which permanently rebinds the audio element — that is
  what broke casting before. Never swap it for a real one.
- Gambler calls `/api/random-show` (whole archive). It used to roll within the loaded year
  only, which is not what the dice imply.
- CrowsNest draws three GeoJSON layers: us-states, europe, extra-countries. Beta drew only
  the first, so the European tours plotted on empty canvas.

## What NOT to do
- Don't fan out sub-agents unless the user explicitly asks — they cost the most tokens (each spins up a fresh context reading `app.py` + `templates/index.html` + several beta files).
- Don't add `.load()` on the audio element when casting/AirPlay is active.
- Don't hardcode `audio.volume = 1` — always route through `_userVol()` (classic) or engine.setVolume (beta).
- Don't add MongoDB indexes beyond 3 per collection.
- Don't remove `Vary: Accept-Encoding` from gzip middleware.
- Don't split beta into per-page bundles beyond what's already lazy — first-paint bundle is small enough.
- Don't ship Archive.org synchronous fetches on new endpoints — cache in MongoDB via a seed script first.
