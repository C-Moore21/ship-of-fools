/**
 * Listen recording — ports the classic UI's `/api/listens` reporting.
 *
 * Without this, nothing in the beta ever told the server a show had been
 * played, so History, Stats, Leaderboard, the "previously listened" ticks in
 * ShowList and every `community_listens` count stayed empty no matter how much
 * you listened.
 *
 * Semantics match classic exactly, because the server upserts on
 * (username, session_id):
 *
 *  - One session per track. A new `session_id` is minted on every trackchange,
 *    so each track becomes its own row rather than one giant blob.
 *  - `seconds` is *accumulated listening*, not playhead position. We sum
 *    currentTime deltas and discard any delta outside (0, 2) so seeking and
 *    scrubbing can't inflate it.
 *  - Under 5s is dropped (the server ignores it too) — that's an accidental tap.
 *  - Flushed every 30s while playing, on pause, on ended, before a track change,
 *    and on page hide via sendBeacon.
 *
 * Attribution comes from the engine's playback context, never from what the
 * user is browsing — the whole point of keeping those separate.
 */
import { getEngine } from './engine';

const FLUSH_INTERVAL_MS = 30_000;
const TICK_MS = 1000;
const MIN_SECONDS = 5;
/** A delta this big means a seek, not elapsed listening. */
const MAX_PLAUSIBLE_DELTA_S = 2;

interface ListenPayload {
  session_id: string;
  track_id: string;
  track_title: string;
  show_id: string;
  show_date: string;
  source_id: string;
  seconds: number;
}

let username: string | null = null;
let seconds = 0;
let lastTime: number | null = null;
let sessionId: string | null = null;
let lastSentSeconds = 0;
let started = false;

function newSession() {
  seconds = 0;
  lastTime = null;
  lastSentSeconds = 0;
  sessionId = Math.random().toString(36).slice(2) + Date.now().toString(36);
}

function payload(): ListenPayload | null {
  const engine = getEngine();
  const ctx = engine.getContext();
  if (!ctx || !sessionId) return null;
  const track = ctx.tracks[ctx.trackIdx];
  if (!track) return null;
  const secs = Math.round(seconds);
  if (secs < MIN_SECONDS) return null;
  return {
    session_id: sessionId,
    track_id: track.id || '',
    track_title: track.title || '',
    show_id: ctx.show.date,
    show_date: ctx.show.date,
    source_id: ctx.source.id || '',
    seconds: secs,
  };
}

function flush() {
  if (!username) return;
  const body = payload();
  if (!body) return;
  // Nothing new accumulated since the last flush — the upsert would be a no-op.
  if (body.seconds <= lastSentSeconds) return;
  lastSentSeconds = body.seconds;
  fetch('/api/listens', {
    method: 'POST',
    credentials: 'include',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }).catch(() => {
    // Best-effort telemetry. A dropped flush is re-sent by the next one,
    // because `seconds` keeps accumulating and the server upserts.
    lastSentSeconds = 0;
  });
}

/** sendBeacon survives page teardown where fetch does not. */
function flushBeacon() {
  if (!username) return;
  const body = payload();
  if (!body) return;
  try {
    navigator.sendBeacon(
      '/api/listens',
      new Blob([JSON.stringify(body)], { type: 'application/json' }),
    );
  } catch {
    /* beacon unavailable — the 30s flush will usually have covered it */
  }
}

/**
 * Tell the recorder who is logged in. Called from the auth layer; passing null
 * (logout) flushes what was accumulated and stops reporting.
 */
export function setListenUser(name: string | null) {
  if (name === username) return;
  if (!name) flush(); // capture the tail before we go anonymous
  username = name;
  if (name && !sessionId) newSession();
}

/**
 * Wire the recorder to the engine. Idempotent — safe to call from an effect
 * that may run twice under StrictMode.
 */
export function initListenRecorder(): () => void {
  if (started) return () => {};
  started = true;
  const engine = getEngine();

  newSession();

  const tick = window.setInterval(() => {
    if (engine.isPlaying() && lastTime !== null) {
      const delta = engine.getCurrentTime() - lastTime;
      if (delta > 0 && delta < MAX_PLAUSIBLE_DELTA_S) seconds += delta;
    }
    lastTime = engine.isPlaying() ? engine.getCurrentTime() : null;
  }, TICK_MS);

  const periodic = window.setInterval(() => {
    if (engine.isPlaying()) flush();
  }, FLUSH_INTERVAL_MS);

  const unsubscribe = engine.on((ev) => {
    switch (ev.type) {
      case 'trackchange':
      case 'showchange':
        // Flush the outgoing track before resetting, or its final seconds are
        // lost — gapless handoff means 'pause' never fires between tracks.
        flush();
        newSession();
        break;
      case 'play':
        lastTime = engine.getCurrentTime();
        break;
      case 'pause':
      case 'ended':
        flush();
        break;
    }
  });

  const onHide = () => flushBeacon();
  window.addEventListener('beforeunload', onHide);
  // iOS Safari often never fires beforeunload; pagehide/visibilitychange do.
  window.addEventListener('pagehide', onHide);
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'hidden') flushBeacon();
  });

  return () => {
    window.clearInterval(tick);
    window.clearInterval(periodic);
    unsubscribe();
    window.removeEventListener('beforeunload', onHide);
    window.removeEventListener('pagehide', onHide);
    started = false;
  };
}
