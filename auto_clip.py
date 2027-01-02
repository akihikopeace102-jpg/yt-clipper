#!/usr/bin/env python3
"""Automated YouTube clipping and Shorts upload pipeline.

The pipeline is free to run:
- Atom RSS feeds for new video discovery (zero YouTube API quota).
- ClipsAI and WhisperX, or YouTube auto captions, for clip selection.
- ffmpeg for vertical rendering and burned-in captions.
- YouTube Data API v3 for uploads using your own OAuth credentials.
"""

import csv
import html
import json
import logging
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from xml.etree import ElementTree

import requests

try:
    import cv2  # type: ignore
except Exception:
    cv2 = None

BASE_DIR = Path(__file__).resolve().parent
CHANNELS_FILE = BASE_DIR / "channels.txt"
PROCESSED_FILE = BASE_DIR / "processed.json"
UPLOADS_LOG_FILE = BASE_DIR / "uploads_log.csv"
WORK_DIR = BASE_DIR / "work"

FEED_URL = "https://www.youtube.com/feeds/videos.xml"
TOKEN_URL = "https://oauth2.googleapis.com/token"
UPLOAD_URL = (
    "https://www.googleapis.com/upload/youtube/v3/videos"
    "?uploadType=resumable&part=snippet,status"
)
OEMBED_URL = "https://www.youtube.com/oembed"

ATOM_NS = "{http://www.w3.org/2005/Atom}"
YT_NS = "{http://www.youtube.com/xml/schemas/2015}"

SHORTS_SUFFIX = " #shorts"
TITLE_MAX_TOTAL = 70
TITLE_BASE_LIMIT = TITLE_MAX_TOTAL - len(SHORTS_SUFFIX) - 1
DEFAULT_QUEUE_DIR = BASE_DIR / "clip_queue"
QUEUE_VERSION = 1

MAX_PAUSE_GAP = 0.20
PAUSE_CUT_THRESHOLD = 0.40
SEGMENT_PAD = 0.08
MIN_SEGMENT_DURATION = 0.05
CAPTION_MAX_WORDS = 3
CAPTION_MAX_CHARS = 18
CAPTION_MAX_DURATION = 1.6
TARGET_MIN_DURATION = 20.0
TARGET_MAX_DURATION = 35.0
LONG_DURATION_CUTOFF = 45.0

ALLOWED_PRIVACY = {"public", "unlisted", "private"}
CAPTION_LANGS = "en.*,en"

UPLOAD_LOG_FIELDS = [
    "timestamp_utc",
    "source_video_id",
    "channel_id",
    "clip_index",
    "clip_score",
    "duration_seconds",
    "uploaded_short_url",
    "title",
    "hook_line",
    "hook_reason",
]

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)

WORD_RE = re.compile(r"\w+(?:['\u2019]\w+)?", re.UNICODE)
WHITESPACE_RE = re.compile(r"\s+")
TAG_RE = re.compile(r"<[^>]*>")
TIMESTAMP_TAG_RE = re.compile(r"<((?:\d{1,2}:)?\d{2}:\d{2}\.\d{3})>")
QUESTION_RE = re.compile(
    r"\b(?:how|why|what|when|where|who|which)\b",
    re.IGNORECASE,
)
HOOK_KEYWORD_RE = re.compile(r"\b(?:never|stop|mistake|secret)\b", re.IGNORECASE)

# Editorial hook signals learned from the best and worst performing Shorts.
# Rewards: story scenarios, imagination, curiosity gaps, named people.
# Penalties: news intros, meeting jargon, report stats, how-tos, product promos.
EDITORIAL_REWARD_PATTERNS = (
    (
        "story",
        re.compile(
            r"\b(?:someone (?:walks|comes|shows|steps) (?:up|in|over)|"
            r"walks? up to|came up to|comes up to|true story|one day|"
            r"last week|years ago|when i was|i was working|i remember|"
            r"we were|he told me|she told me|they told me|this guy|"
            r"this woman|my (?:friend|dad|mom|boss|brother|sister|kid|son|"
            r"daughter|wife|husband|team|client|coworker)|we built|i built|"
            r"i found|i discovered|so (?:this|there was)|let me tell you|"
            r"i (?:just )?(?:want|wanted|need|needed|had|have) "
            r"to (?:buy|sell|tell|show|try|ask))\b",
            re.IGNORECASE,
        ),
        2.0,
    ),
    (
        "imagination",
        re.compile(
            r"\b(?:imagine|picture this|you can imagine|think about it|"
            r"what if|suppose)\b",
            re.IGNORECASE,
        ),
        1.5,
    ),
    (
        "curiosity",
        re.compile(
            r"\b(?:here'?s where|here'?s why|here'?s how|here'?s what|"
            r"where it gets|here'?s the thing|here'?s the crazy|"
            r"the crazy thing|turns? out|it turns out|you won'?t believe|"
            r"wait (?:until|for it)|what happens next|"
            r"nobody (?:knows|talks|tells)|no one (?:knows|talks|tells)|"
            r"what nobody|nobody tells you|"
            r"the (?:secret|truth|reason|catch|kicker)|secret|hidden|"
            r"this is where|the problem is|it gets weirder|that'?s when|"
            r"little did|nobody expected|plot twist|mystery|unexplained|"
            r"for (?:decades|centuries)|changed everything|blew my mind|"
            r"mind[- ]blowing|actually works|first (?:ever|time)|"
            r"the (?:craziest|weirdest|strangest|wildest|insane|biggest|"
            r"smallest|fastest|slowest|hottest|coldest|most powerful|"
            r"most dangerous|most expensive))\b",
            re.IGNORECASE,
        ),
        1.5,
    ),
    (
        "named_subject",
        re.compile(
            r"\b(?:here'?s|meet|this is)\s+[a-z]+(?:\s+[a-z]+){0,2}\s+"
            r"(?:from|at)\s+[a-z0-9]+",
            re.IGNORECASE,
        ),
        1.5,
    ),
    (
        "authority",
        re.compile(
            r"\b(?:researchers|scientists|engineers|professors|study|paper|"
            r"team)\s+(?:at|from)\s+[a-z0-9]+",
            re.IGNORECASE,
        ),
        1.5,
    ),
    (
        "discovery",
        re.compile(
            r"\b(?:(?:scientists|researchers|engineers|physicists|astronomers|"
            r"biologists|chemists|archaeologists|a team|the team)"
            r"(?:\s+(?:at|from)\s+[a-z0-9]+)?\s+"
            r"(?:just |have |had |recently )?(?:found|discovered|built|"
            r"created|invented|detected|observed|designed|made)|"
            r"(?:found|discovered|built|created|invented) a new (?:species|"
            r"planet|exoplanet|material|battery)|"
            r"just (?:found|discovered)|new (?:species|planet|exoplanet))\b",
            re.IGNORECASE,
        ),
        1.5,
    ),
)

EDITORIAL_PENALTY_PATTERNS = (
    (
        "news_intro",
        re.compile(
            r"\b(?:welcome (?:back )?to|news recap|in today'?s "
            r"(?:video|episode|show)|let'?s get started|thanks for watching|"
            r"don'?t forget to subscribe|hey guys|what'?s up guys|"
            r"in this video|today we'?re going to|before we get started|"
            r"quick announcement)\b",
            re.IGNORECASE,
        ),
        2.0,
    ),
    (
        "jargon",
        re.compile(
            r"\b(?:where do we stand|stop,? start,? (?:and )?continue|"
            r"action items?|takeaways?|circle back|stakeholders?|roadmap|"
            r"synerg(?:y|ies)|alignment|kpis?|key performance|per employee|"
            r"headcount|quarterly|at the end of the day|low hanging fruit|"
            r"move the needle|deep dive|bandwidth|learnings|ideate|fiscal|"
            r"year over year|yoy|roi|okrs?|ltv|cac|arr|mrr|go to market|"
            r"product[- ]market fit|top of funnel|bottom line|net net|"
            r"touch base|optics|north star)\b",
            re.IGNORECASE,
        ),
        1.75,
    ),
    (
        "report_stats",
        re.compile(
            r"\b(?:the total [a-z ]{1,30}? is|median\b|statistics show|"
            r"according to (?:a|the|new|recent)?\s*"
            r"(?:report|study|survey|data|research)|data shows|"
            r"research shows|survey (?:found|shows)|report (?:found|shows)|"
            r"study (?:found|shows)|on average|the average|percent of|"
            r"in total)\b",
            re.IGNORECASE,
        ),
        1.5,
    ),
    (
        "procedural",
        re.compile(
            r"\b(?:if you (?:update|click|open|go|change|set|enable|disable|"
            r"install|use)|step (?:one|two|three|\d)|click on|"
            r"make sure (?:to|you)|you can (?:use|set|change|enable|disable)|"
            r"how to|first you|then you|next you|you'?ll need|"
            r"open up the|click the|navigate to|step by step|tutorial)\b",
            re.IGNORECASE,
        ),
        1.5,
    ),
    (
        "promo",
        re.compile(
            r"\b(?:waterproof|sneakers?|coupon|discount|promo code|"
            r"link in (?:the )?(?:bio|description)|shop now|buy now|"
            r"order now|sponsored|our sponsor|use code|% off|limited time|"
            r"available now|pre-?order|use my link|sign up|free trial|"
            r"just launched|on sale|hurry|limited stock|affiliate|"
            r"brought to you by)\b",
            re.IGNORECASE,
        ),
        1.75,
    ),
)

CLIP_HYGIENE_PENALTY_RE = re.compile(
    r"\b(?:like and subscribe|hit (?:the )?bell|comment below|"
    r"link in (?:the )?(?:bio|description)|use (?:my|our) (?:link|code)|"
    r"sponsored by|brought to you by|thanks to (?:our )?sponsor|"
    r"thanks for watching|see you in the next (?:one|video))\b",
    re.IGNORECASE,
)

DANGLING_END_RE = re.compile(
    r"^(?:and|or|but|so|because|when|if|to|of|for|with|that|the|a|an|in|"
    r"on|at|as|like|than|while|which|who|whose|where|how|why|what|is|are|"
    r"was|were|be|been|being|have|has|had|will|would|could|should|can|may|"
    r"might|must|do|does|did|not)$",
    re.IGNORECASE,
)

NON_SPEECH_RE = re.compile(r"^(?:\[[^\]]*\]|\([^)]*\)|[\s\u266a\u266b\u266c])+$")
SENTENCE_RE = re.compile(r"[^.!?\u3002\uff01\uff1f]+[.!?\u3002\uff01\uff1f]*")
LEADING_FILLER_RE = re.compile(
    r"^(?:so|and|but|well|now|okay|ok|yeah|yep|yup|right|alright|"
    r"anyway|basically|honestly|you know|i mean|i think|i guess|"
    r"i read that|i heard that|i would say|i feel like)\b[\s,;:]*",
    re.IGNORECASE,
)

HOOK_TRIGGER_PATTERN = (
    r"(?:here'?s where|here'?s why|here'?s how|here'?s what|"
    r"here'?s the thing|here'?s the crazy|where it gets|"
    r"the crazy thing|the thing is|the secret|the truth|the reason|"
    r"the problem is|the catch|the kicker|the answer is|"
    r"turns? out|it turns out|you won'?t believe|wait until|wait for it|"
    r"what nobody (?:tells|talks about|knows)|"
    r"nobody (?:tells|talks about|knows)|no one (?:tells|talks about|knows)|"
    r"what nobody tells you|nobody tells you|"
    r"imagine|picture this|what if|suppose|one day|true story|"
    r"this (?:guy|woman|man|person|company|thing)|so this|"
    r"actually works|changed everything|blew my mind|mind[- ]blowing|"
    r"first (?:ever|time)|did you know|have you ever|"
    r"what happens next|what happened next|plot twist|little did|"
    r"nobody expected|for (?:decades|centuries)|"
    r"the (?:craziest|weirdest|strangest|wildest|insane|biggest|"
    r"smallest|fastest|slowest|hottest|coldest|most powerful|"
    r"most dangerous|most expensive))"
)
HOOK_TRIGGER_RE = re.compile(
    r"\b" + HOOK_TRIGGER_PATTERN + r"\b", re.IGNORECASE
)
HOOK_START_RE = re.compile(
    r"^" + HOOK_TRIGGER_PATTERN + r"\b", re.IGNORECASE
)
FILLER_WORD_RE = re.compile(
    r"^(?:um+|uh+|uhh+|erm+|er+|ah+|ahh+|hmm+|mm+|mmm+|mhm+|"
    r"uh-huh|huh|eh)$",
    re.IGNORECASE,
)
FILLER_REMOVAL_RE = re.compile(
    r"(?i)(?:,\s*)?(?<!\w)(?:um+|uh+|uhh+|erm+|hmm+|mm+|mmm+|mhm+)"
    r"(?!\w)(?:\s*,)?"
)
SETUP_PREFIX_RE = re.compile(
    r"^(?:(?:um+|uh+|uhh+|erm+|er+|ah+|ahh+|hmm+|mm+|mmm+|mhm+|"
    r"so|and|but|well|now|okay|ok|anyway|basically|honestly|"
    r"right|alright|yeah|yes|"
    r"(?:hey|hi|hello|yo)(?: guys| everyone| everybody| folks)?|"
    r"welcome back(?: to (?:the )?(?:channel|show|podcast|video))?|"
    r"welcome to (?:the )?(?:channel|show|podcast|video)|"
    r"good (?:morning|afternoon|evening)(?: everyone| guys| everybody)?|"
    r"thanks(?: so much)? for (?:watching|joining|being here)|"
    r"before we (?:get|got) started|"
    r"let'?s (?:get started|get into it|begin|dive in)|"
    r"today we(?:'?re| are) (?:going to|gonna|talking about|talk about)|"
    r"in (?:today'?s|this) (?:video|episode)|"
    r"quick (?:question|announcement))(?: |$))+"
)
TENSION_CUE_RE = re.compile(
    r"\b(?:but|until|then|suddenly|so|because|however|instead|actually|"
    r"wait|next thing|what happened|and then|the problem|the reason|"
    r"which means|that means|as a result|turns out|here'?s)\b",
    re.IGNORECASE,
)
TITLE_TRAILING_DROP_RE = re.compile(
    r"(?i)\s+(?:and|or|but|so|because|when|if|to|of|for|with|"
    r"that|the|a|an|in|on|at|as|like|than|while|which|who|whose|"
    r"where|how|why|what|is|are|was|were|will|would|could|should|"
    r"can|may|might|must|not|there'?s|that'?s|it'?s|i'?m|you'?re|"
    r"we'?re|they'?re|"
    r"he'?s|she'?s|this is|and then|into|about|from|by|during|over|"
    r"under|between|after|before|without|within|through)\s*$"
)
TITLE_WEAK_OPENERS_RE = re.compile(
    r"^(?:yeah|yep|yup|well|so|okay|ok|right|alright|i think|i guess|"
    r"i read|i would say|we were talking|there was like|"
    r"this actually goes|it'?s like|you know|kind of|sort of|window)\b",
    re.IGNORECASE,
)

STOPWORDS = frozenset(
    """
    a about above actually after again against all almost along already also
    although always am among an and another any anyone anything are around as
    at away back be because been before being below between both but by can
    cannot cant could couldnt did didnt do does doesnt doing dont down during
    each either else enough even ever every everyone everything for from
    further get gets getting go goes going gone got gotten guy guys had hadnt
    has hasnt have havent having he her here hers herself him himself his how
    however i if im in into is isnt it its itself just keep kind know known
    last least less let lets like likely little look lot lots made make makes
    making many may maybe me mean might mine more most much must my myself
    need needs neither never new next no nor not nothing now of off often oh
    okay on once one only onto or other others our ours ourselves out over
    own part people perhaps put quite rather really right said same say says
    see seem seen she should shouldnt since so some someone something sometimes
    still such sure take taken talk tell than thank thanks that thats the
    their theirs them themselves then there theres these they thing things
    think this those though through thus time times to today too took toward
    try two under until up upon us use used using very via want wanted wants
    was wasnt way we well went were werent what whats when where whether which
    while who whole whom why will with within without wont would wouldnt yeah
    year years yes yet you your youre yours yourself yourselves
    http https www com
    """.split()
)

FALLBACK_HASHTAGS = ("shorts", "clips", "trending")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
LOG = logging.getLogger("auto_clip")


class UploadLimitReached(RuntimeError):
    pass


@dataclass(frozen=True)
class Config:
    min_dur: float
    max_dur: float
    max_clips_per_source: int
    max_queue_clips: int
    run_time_budget_seconds: float
    use_fast_fallback: bool
    privacy: str
    cta_text: str
    affiliate_url: str
    long_video_seconds: float
    min_clip_score: float
    daily_upload_limit: int
    face_tracking: bool
    tighten_pacing: bool


@dataclass
class SourceVideo:
    video_id: str
    title: str
    url: str
    channel_id: str = ""
    published_ts: float = 0.0


@dataclass
class TimedWord:
    start: float
    end: float
    text: str


@dataclass
class PacingTimeline:
    segments: list
    words: list
    duration: float
    removed_fillers: int = 0
    removed_pauses: int = 0
    tightened: bool = False


@dataclass
class ClipCandidate:
    start: float
    end: float
    score: float
    transcript: str
    hook_text: str
    word_count: int
    density: float
    hook_score: float
    density_score: float
    intro_penalty: float
    editorial_score: float
    shape_score: float

    @property
    def duration(self):
        return self.end - self.start


def env_float(name, default):
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        LOG.warning("Invalid %s=%r, using %s", name, raw, default)
        return default


def env_int(name, default):
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        LOG.warning("Invalid %s=%r, using %s", name, raw, default)
        return default


def env_flag(name, default=False):
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    LOG.warning("Invalid %s=%r, using %s", name, raw, default)
    return default


def load_config():
    min_dur = env_float("MIN_DUR", 20.0)
    max_dur = env_float("MAX_DUR", 58.0)
    if min_dur <= 0:
        LOG.warning("MIN_DUR must be positive. Using 20.")
        min_dur = 20.0
    if max_dur <= min_dur:
        LOG.warning("MAX_DUR must be greater than MIN_DUR. Using 58.")
        max_dur = max(58.0, min_dur + 1.0)

    max_clips_per_source = env_int("MAX_CLIPS_PER_SOURCE", 8)
    if max_clips_per_source < 0:
        LOG.warning("MAX_CLIPS_PER_SOURCE cannot be negative. Using 8.")
        max_clips_per_source = 8

    max_queue_clips = env_int("MAX_QUEUE_CLIPS", 16)
    if max_queue_clips < 1:
        LOG.warning("MAX_QUEUE_CLIPS must be at least 1. Using 16.")
        max_queue_clips = 16

    run_time_budget_minutes = env_float("RUN_TIME_BUDGET_MINUTES", 30.0)
    if run_time_budget_minutes < 0:
        LOG.warning("RUN_TIME_BUDGET_MINUTES cannot be negative. Using 30.")
        run_time_budget_minutes = 30.0

    privacy = os.getenv("YT_PRIVACY", "public").strip().lower() or "public"
    if privacy not in ALLOWED_PRIVACY:
        raise ValueError(
            "YT_PRIVACY must be one of: " + ", ".join(sorted(ALLOWED_PRIVACY))
        )

    long_video_minutes = env_float("LONG_VIDEO_FAST_FALLBACK_MINUTES", 45.0)
    if long_video_minutes < 0:
        LOG.warning("LONG_VIDEO_FAST_FALLBACK_MINUTES cannot be negative. Using 45.")
        long_video_minutes = 45.0

    min_clip_score = env_float("MIN_CLIP_SCORE", 6.5)
    if min_clip_score < 0:
        LOG.warning("MIN_CLIP_SCORE cannot be negative. Using 6.5.")
        min_clip_score = 6.5

    daily_upload_limit = env_int("DAILY_UPLOAD_LIMIT", 10)
    if daily_upload_limit < 0:
        LOG.warning("DAILY_UPLOAD_LIMIT cannot be negative. Using 10.")
        daily_upload_limit = 10

    return Config(
        min_dur=min_dur,
        max_dur=max_dur,
        max_clips_per_source=max_clips_per_source,
        max_queue_clips=max_queue_clips,
        run_time_budget_seconds=run_time_budget_minutes * 60.0,
        use_fast_fallback=env_flag("USE_FAST_FALLBACK"),
        privacy=privacy,
        cta_text=os.getenv("CTA_TEXT", "").strip(),
        affiliate_url=os.getenv("AFFILIATE_URL", "").strip(),
        long_video_seconds=long_video_minutes * 60.0,
        min_clip_score=min_clip_score,
        daily_upload_limit=daily_upload_limit,
        face_tracking=env_flag("FACE_TRACKING", True),
        tighten_pacing=env_flag("TIGHTEN_PACING", True),
    )


def load_channels(path=CHANNELS_FILE):
    if not path.exists():
        LOG.warning("channels.txt not found: %s", path)
        return []

    channels = []
    seen = set()
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        value = value.split("#", 1)[0].strip()
        if value and value not in seen:
            seen.add(value)
            channels.append(value)
    return channels


def load_processed(path=PROCESSED_FILE):
    if not path.exists():
        LOG.warning("processed.json not found. Starting with an empty list.")
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("Could not read processed.json: %s" % exc) from exc
    if not isinstance(data, list):
        raise RuntimeError("processed.json must contain a JSON list.")
    return [str(item) for item in data]


def save_processed(processed, path=PROCESSED_FILE):
    temp_path = path.with_name(path.name + ".tmp")
    try:
        temp_path.write_text(
            json.dumps(processed, indent=2) + "\n",
            encoding="utf-8",
        )
        temp_path.replace(path)
    finally:
        if temp_path.exists():
            temp_path.unlink()


def append_upload_log(row, path=UPLOADS_LOG_FILE):
    existing_rows = []
    old_fields = None
    if path.exists() and path.stat().st_size > 0:
        try:
            with path.open(newline="", encoding="utf-8") as handle:
                reader = csv.DictReader(handle)
                old_fields = reader.fieldnames or []
                existing_rows = list(reader)
        except OSError:
            old_fields = []
            existing_rows = []

    if old_fields and list(old_fields) != UPLOAD_LOG_FIELDS:
        temp_path = path.with_name(path.name + ".tmp")
        try:
            with temp_path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(
                    handle,
                    fieldnames=UPLOAD_LOG_FIELDS,
                    lineterminator="\n",
                    extrasaction="ignore",
                )
                writer.writeheader()
                for old_row in existing_rows:
                    writer.writerow(
                        {
                            field: old_row.get(field) or ""
                            for field in UPLOAD_LOG_FIELDS
                        }
                    )
            temp_path.replace(path)
        finally:
            if temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass
        has_content = True
    else:
        has_content = bool(old_fields)

    with path.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=UPLOAD_LOG_FIELDS,
            lineterminator="\n",
        )
        if not has_content:
            writer.writeheader()
        writer.writerow(row)


def utc_now_iso():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )


def resolve_queue_dir():
    value = os.getenv("CLIP_QUEUE_DIR", "").strip()
    if value:
        return Path(value).expanduser()
    return DEFAULT_QUEUE_DIR


def queue_entry_sort_key(entry):
    try:
        score = float(entry.get("score", 0.0))
    except (TypeError, ValueError):
        score = 0.0
    return (
        -score,
        str(entry.get("queued_at_utc", "")),
        str(entry.get("id", "")),
    )


def load_queue(queue_dir=None):
    directory = queue_dir or resolve_queue_dir()
    path = directory / "queue.json"
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("Could not read clip queue: %s" % exc) from exc
    if isinstance(data, dict):
        clips = data.get("clips", [])
    else:
        clips = data
    if not isinstance(clips, list):
        raise RuntimeError("queue.json must contain a clips list.")
    entries = []
    for item in clips:
        if isinstance(item, dict) and item.get("file"):
            entries.append(item)
    return sorted(entries, key=queue_entry_sort_key)


def save_queue(clips, queue_dir=None):
    directory = queue_dir or resolve_queue_dir()
    (directory / "clips").mkdir(parents=True, exist_ok=True)
    ordered = sorted(clips, key=queue_entry_sort_key)
    payload = {"version": QUEUE_VERSION, "clips": ordered}
    path = directory / "queue.json"
    temp_path = path.with_name(path.name + ".tmp")
    try:
        temp_path.write_text(
            json.dumps(payload, indent=2) + "\n",
            encoding="utf-8",
        )
        temp_path.replace(path)
    finally:
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass


def queue_entry_path(entry, queue_dir):
    return queue_dir / str(entry.get("file", ""))


def upload_window_start_utc(now=None):
    now = now or datetime.now(timezone.utc)
    return now - timedelta(hours=24)


def count_uploads_since(start_utc, path=UPLOADS_LOG_FILE):
    try:
        with path.open(newline="", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
    except OSError:
        return 0
    count = 0
    for row in rows:
        raw = (row.get("timestamp_utc") or "").strip()
        if not raw:
            continue
        try:
            stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            continue
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        if stamp >= start_utc:
            count += 1
    return count


def is_upload_limit_error(text):
    lowered = (text or "").lower()
    return (
        "uploadlimitexceeded" in lowered
        or "exceeded the number of videos" in lowered
    )


def feed_urls(channel_id):
    urls = []
    if channel_id.startswith("UC"):
        urls.append(
            "%s?playlist_id=UULF%s" % (FEED_URL, channel_id[2:])
        )
    urls.append("%s?channel_id=%s" % (FEED_URL, channel_id))
    return urls


def parse_rss_timestamp(value):
    if not value:
        return 0.0
    try:
        return datetime.fromisoformat(
            value.strip().replace("Z", "+00:00")
        ).timestamp()
    except ValueError:
        return 0.0


def parse_feed(content):
    try:
        root = ElementTree.fromstring(content)
    except ElementTree.ParseError as exc:
        LOG.warning("Invalid RSS XML: %s", exc)
        return []

    videos = []
    for entry in root.findall("%sentry" % ATOM_NS):
        video_id_node = entry.find("%svideoId" % YT_NS)
        if video_id_node is None or not (video_id_node.text or "").strip():
            continue

        video_id = video_id_node.text.strip()
        title_node = entry.find("%stitle" % ATOM_NS)
        if title_node is not None:
            title = "".join(title_node.itertext())
            title = WHITESPACE_RE.sub(" ", title).strip()
        else:
            title = ""
        title = title or "Untitled video"

        url = "https://www.youtube.com/watch?v=%s" % video_id
        for link in entry.findall("%slink" % ATOM_NS):
            href = link.attrib.get("href", "")
            if link.attrib.get("rel") == "alternate" and href:
                url = href
                break

        # The channel_id fallback feed also lists Shorts and live items.
        # Only long-form uploads from the UULF feed are clipping sources.
        if "/shorts/" in url:
            continue

        published_node = entry.find("%spublished" % ATOM_NS)
        published_ts = parse_rss_timestamp(
            published_node.text if published_node is not None else ""
        )
        videos.append(
            SourceVideo(
                video_id=video_id,
                title=title,
                url=url,
                published_ts=published_ts,
            )
        )
    return videos


def make_http_session():
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def fetch_channel_videos(channel_id, session):
    for url in feed_urls(channel_id):
        response = None
        last_error = None
        for attempt in range(2):
            try:
                response = session.get(url, timeout=30)
                response.raise_for_status()
                break
            except requests.RequestException as exc:
                response = None
                last_error = exc
                if attempt == 0:
                    time.sleep(2.0)
        if response is None:
            LOG.warning(
                "Feed request failed for %s at %s: %s",
                channel_id,
                url,
                last_error,
            )
            continue

        videos = parse_feed(response.content)
        if videos:
            for video in videos:
                video.channel_id = channel_id
            LOG.info(
                "Channel %s: found %d videos in %s",
                channel_id,
                len(videos),
                url,
            )
            return videos
        LOG.warning(
            "Feed was empty or invalid for %s at %s",
            channel_id,
            url,
        )
    return []


def discover_unseen_videos(channels, processed):
    processed_set = set(processed)
    unseen = []
    seen_ids = set()

    with make_http_session() as session:
        for channel_id in channels:
            videos = fetch_channel_videos(channel_id, session)
            if not videos:
                continue

            channel_unseen = [
                video
                for video in videos
                if video.video_id not in processed_set
                and video.video_id not in seen_ids
            ]
            for video in channel_unseen:
                seen_ids.add(video.video_id)
                unseen.append(video)

            if channel_unseen:
                LOG.info(
                    "Channel %s: %d unseen video(s), newest is %s (%s)",
                    channel_id,
                    len(channel_unseen),
                    channel_unseen[0].video_id,
                    channel_unseen[0].title,
                )
            else:
                LOG.info("Channel %s: no unseen videos in the feed", channel_id)

    # Freshest first so new uploads are clipped before older backlog.
    unseen.sort(key=lambda video: video.published_ts, reverse=True)
    if unseen:
        LOG.info(
            "Discovered %d unseen source video(s). Newest is %s from %s.",
            len(unseen),
            unseen[0].video_id,
            unseen[0].channel_id or "unknown",
        )
    return unseen


def extract_video_id(url):
    patterns = (
        r"(?:v=|/shorts/|youtu\.be/|/embed/|/live/)([A-Za-z0-9_-]{11})",
        r"^([A-Za-z0-9_-]{11})$",
    )
    for pattern in patterns:
        match = re.search(pattern, url)
        if match:
            return match.group(1)
    return ""


def fetch_oembed_title(video_url):
    try:
        response = requests.get(
            OEMBED_URL,
            params={"url": video_url, "format": "json"},
            headers={"User-Agent": USER_AGENT},
            timeout=30,
        )
        response.raise_for_status()
        title = response.json().get("title", "")
        title = WHITESPACE_RE.sub(" ", str(title)).strip()
        return title or "YouTube video"
    except (requests.RequestException, ValueError):
        LOG.warning("Could not fetch oEmbed title for %s", video_url)
        return "YouTube video"


def resolve_target_video(target_url):
    target_url = target_url.strip()
    video_id = extract_video_id(target_url)
    if not video_id:
        raise ValueError(
            "TARGET_URL must be a YouTube video URL containing an 11 character ID."
        )
    canonical_url = "https://www.youtube.com/watch?v=%s" % video_id
    return SourceVideo(
        video_id=video_id,
        title=fetch_oembed_title(canonical_url),
        url=canonical_url,
        channel_id="manual",
    )


def reset_work_dir():
    if WORK_DIR.exists():
        shutil.rmtree(WORK_DIR)
    WORK_DIR.mkdir(parents=True, exist_ok=True)


def cleanup_work_dir():
    shutil.rmtree(WORK_DIR, ignore_errors=True)
    LOG.info("Cleaned up temporary files in %s", WORK_DIR)


def ytdlp_command():
    return [sys.executable, "-m", "yt_dlp"]


def cookie_args():
    path_value = os.getenv("YT_COOKIES_FILE", "").strip()
    if not path_value:
        return []
    cookie_path = Path(path_value).expanduser()
    try:
        if cookie_path.is_file() and cookie_path.stat().st_size > 0:
            return ["--cookies", str(cookie_path)]
    except OSError:
        return []
    return []


def run_command(command, description, cwd=BASE_DIR):
    LOG.info("%s", description)
    LOG.debug(
        "Running: %s",
        " ".join(shlex.quote(str(part)) for part in command),
    )
    completed = subprocess.run(
        command,
        cwd=str(cwd),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if completed.returncode != 0:
        output = (completed.stdout or "").strip()
        tail = "\n".join(output.splitlines()[-30:])
        raise RuntimeError(
            "%s failed with exit code %s.\n%s"
            % (description, completed.returncode, tail)
        )
    return completed


def run_ytdlp(options, url, description):
    command = (
        ytdlp_command()
        + ["--no-playlist"]
        + list(options)
        + cookie_args()
        + [url]
    )
    return run_command(command, description)


def download_video(video):
    output_path = WORK_DIR / ("%s.mp4" % video.video_id)
    options = [
        "--no-progress",
        "-f",
        "bv*[height<=720][ext=mp4]+ba[ext=m4a]/b[ext=mp4]/b",
        "--merge-output-format",
        "mp4",
        "-o",
        str(output_path),
    ]
    run_ytdlp(
        options,
        video.url,
        "Downloading %s at up to 720p" % video.video_id,
    )
    if not output_path.is_file() or output_path.stat().st_size == 0:
        raise RuntimeError("yt-dlp did not create %s" % output_path)
    return output_path


def download_auto_captions(video):
    template = str(WORK_DIR / ("%s.%%(ext)s" % video.video_id))
    options = [
        "--no-progress",
        "--skip-download",
        "--write-auto-subs",
        "--sub-format",
        "vtt",
        "--sub-langs",
        CAPTION_LANGS,
        "-o",
        template,
    ]
    run_ytdlp(
        options,
        video.url,
        "Downloading automatic captions for %s" % video.video_id,
    )

    caption_files = sorted(WORK_DIR.glob("%s*.vtt" % video.video_id))
    if not caption_files:
        LOG.warning("No automatic caption file found for %s", video.video_id)
        return None

    preferred_names = [
        "%s.en-orig.vtt" % video.video_id,
        "%s.en.vtt" % video.video_id,
        "%s.en-US.vtt" % video.video_id,
    ]
    for name in preferred_names:
        candidate = WORK_DIR / name
        if candidate in caption_files:
            return candidate
    return caption_files[0]


def normalize_whitespace(text):
    return WHITESPACE_RE.sub(" ", str(text or "")).strip()


def count_words(text):
    return len(WORD_RE.findall(text or ""))


def join_words(words):
    return normalize_whitespace(" ".join(word.text for word in words))


def words_from_transcription(transcription):
    words = []
    for info in transcription.get_word_info():
        text = normalize_whitespace(info.get("word", ""))
        start = info.get("start_time")
        end = info.get("end_time")
        if not text or start is None:
            continue
        start = float(start)
        end = float(end) if end is not None else start + 0.15
        if end <= start:
            end = start + 0.05
        words.append(TimedWord(start=start, end=end, text=text))
    words.sort(key=lambda word: (word.start, word.end))
    return words


def words_in_window(words, start, end):
    return [
        word
        for word in words
        if word.end > start + 0.01 and word.start < end - 0.01
    ]


def parse_timestamp(value):
    value = value.strip().split()[0].replace(",", ".")
    parts = value.split(":")
    if len(parts) == 2:
        hours = 0
        minutes = int(parts[0])
        seconds = float(parts[1])
    elif len(parts) == 3:
        hours = int(parts[0])
        minutes = int(parts[1])
        seconds = float(parts[2])
    else:
        raise ValueError("Unsupported timestamp: %s" % value)
    return hours * 3600.0 + minutes * 60.0 + seconds


def clean_caption_text(text):
    text = TAG_RE.sub("", text)
    text = html.unescape(text)
    return normalize_whitespace(text)


def words_from_text_interval(text, start, end):
    tokens = clean_caption_text(text).split()
    if not tokens:
        return []

    start = max(0.0, float(start))
    end = float(end)
    span = max(0.0, end - start)
    if span <= 0:
        span = 0.05 * len(tokens)

    weights = [max(1, len(token)) for token in tokens]
    total_weight = float(sum(weights))
    cursor = start
    words = []
    for index, token in enumerate(tokens):
        duration = span * weights[index] / total_weight
        token_end = cursor + duration
        if index == len(tokens) - 1:
            token_end = max(token_end, start + span)
        if token_end <= cursor:
            token_end = cursor + 0.01
        words.append(
            TimedWord(start=round(cursor, 3), end=round(token_end, 3), text=token)
        )
        cursor = token_end
    return words


def parse_vtt_line_words(raw_line, cue_start, cue_end, recent_lines):
    cleaned = clean_caption_text(raw_line)
    if not cleaned:
        return []
    if NON_SPEECH_RE.match(cleaned):
        return []

    lookup = cleaned.casefold()
    if lookup in recent_lines:
        return []
    recent_lines.append(lookup)

    parts = TIMESTAMP_TAG_RE.split(raw_line)
    if len(parts) == 1:
        return words_from_text_interval(cleaned, cue_start, cue_end)

    segments = []
    current_time = cue_start
    for index, part in enumerate(parts):
        if index % 2 == 1:
            try:
                current_time = parse_timestamp(part)
            except ValueError:
                pass
            continue
        segment_text = clean_caption_text(part)
        if segment_text:
            segments.append((current_time, segment_text))

    if not segments:
        return words_from_text_interval(cleaned, cue_start, cue_end)

    words = []
    for index, (segment_start, segment_text) in enumerate(segments):
        if index + 1 < len(segments):
            segment_end = segments[index + 1][0]
        else:
            estimated = segment_start + max(
                0.3,
                0.36 * len(segment_text.split()),
            )
            if cue_end > segment_start:
                segment_end = min(cue_end, estimated)
            else:
                segment_end = estimated
        if segment_end <= segment_start:
            segment_end = segment_start + 0.05
        words.extend(
            words_from_text_interval(segment_text, segment_start, segment_end)
        )
    return words


def parse_vtt_words(vtt_text):
    lines = vtt_text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    words = []
    recent_lines = deque(maxlen=6)
    index = 0

    while index < len(lines):
        line = lines[index].strip()
        if "-->" not in line:
            index += 1
            continue

        left, right = line.split("-->", 1)
        try:
            cue_start = parse_timestamp(left.strip().split()[0])
            cue_end = parse_timestamp(right.strip().split()[0])
        except (ValueError, IndexError):
            index += 1
            continue
        index += 1

        cue_lines = []
        while index < len(lines):
            raw_line = lines[index].strip()
            if "-->" in raw_line:
                break
            if raw_line == "":
                if cue_lines:
                    break
                index += 1
                continue
            cue_lines.append(raw_line)
            index += 1

        for raw_line in cue_lines:
            words.extend(
                parse_vtt_line_words(raw_line, cue_start, cue_end, recent_lines)
            )

    words.sort(key=lambda word: (word.start, word.end))
    return words


def read_vtt_words(path):
    text = Path(path).read_text(encoding="utf-8-sig", errors="replace")
    return parse_vtt_words(text)


def ends_sentence(text):
    stripped = (text or "").rstrip(" \t\n\"'')]}\u00bb\u201d\u2019")
    return bool(stripped) and stripped[-1] in ".!?\u3002\uff01\uff1f\u2026"


def strip_token_punct(text):
    cleaned = str(text or "").replace("\u2019", "'")
    return re.sub(r"^[^\w']+|[^\w']+$", "", cleaned, flags=re.UNICODE)


def setup_tokens_text(words):
    tokens = []
    for word in words:
        token = strip_token_punct(word.text).lower()
        if token:
            tokens.append(token)
    return " ".join(tokens), tokens


def leading_setup_word_count(words, max_seconds=None):
    if len(words) < 2:
        return 0
    tokens_text, tokens = setup_tokens_text(words[:16])
    if not tokens:
        return 0
    match = SETUP_PREFIX_RE.match(tokens_text)
    if not match:
        return 0
    consumed_tokens = len(match.group(0).split())
    if consumed_tokens <= 0 or consumed_tokens >= len(tokens):
        return 0
    seen = 0
    for index, word in enumerate(words):
        if not strip_token_punct(word.text):
            continue
        if seen == consumed_tokens:
            if max_seconds is not None and word.start - words[0].start > max_seconds:
                return 0
            return index
        seen += 1
    return 0


def trim_leading_setup(start, window_words, max_seconds=3.5):
    words = sorted(window_words, key=lambda word: (word.start, word.end))
    words = [word for word in words if word.end > start + 0.01]
    if not words:
        return start, window_words
    consumed = leading_setup_word_count(words, max_seconds=max_seconds)
    if consumed <= 0:
        return start, words
    new_start = words[consumed].start
    if new_start <= start or new_start >= words[-1].end:
        return start, words
    trimmed = [word for word in words if word.end > new_start + 0.01]
    if len(trimmed) < 2:
        return start, words
    return new_start, trimmed


def is_filler_word(text):
    token = strip_token_punct(text).lower()
    return bool(token) and bool(FILLER_WORD_RE.match(token))


def looks_like_question(text):
    cleaned = normalize_whitespace(text)
    if "?" in cleaned:
        return True
    lowered = LEADING_FILLER_RE.sub("", cleaned.lower()).strip()
    if not lowered:
        return False
    if lowered.startswith(("where it gets", "here's where", "here is where")):
        return False
    if re.match(r"^(?:why|how|what|when|where|who|which)\b", lowered):
        return True
    if re.match(
        r"^(?:do|does|did|is|are|was|were|can|could|would|should|"
        r"will|have|has|had)\s+",
        lowered,
    ):
        return True
    return False


def trim_to_nearby_trigger(
    start,
    window_words,
    max_jump_seconds=2.5,
    max_prefix_words=4,
):
    words = sorted(window_words, key=lambda word: (word.start, word.end))
    words = [word for word in words if word.end > start + 0.01]
    if len(words) < 3:
        return start, window_words
    for offset in range(1, min(len(words), max_prefix_words + 1)):
        snippet = join_words(words[offset:offset + 5])
        if not HOOK_START_RE.match(snippet):
            continue
        if words[offset].start - words[0].start > max_jump_seconds:
            return start, words
        new_start = words[offset].start
        trimmed = [word for word in words if word.end > new_start + 0.01]
        if len(trimmed) < 2 or new_start <= start or new_start >= words[-1].end:
            return start, words
        return new_start, trimmed
    return start, words


def has_sustained_tension(start, end, window_words):
    duration = end - start
    if duration <= LONG_DURATION_CUTOFF:
        return True
    words = sorted(
        (
            word
            for word in window_words
            if word.end > start + 0.01 and word.start < end - 0.01
        ),
        key=lambda word: (word.start, word.end),
    )
    if len(words) < 12:
        return False
    for prev_word, next_word in zip(words, words[1:]):
        if next_word.start - prev_word.end > 1.5:
            return False

    blocks = []
    cursor = start
    while cursor < end - 0.2:
        block_end = min(end, cursor + 6.0)
        if end - block_end < 2.0:
            block_end = end
        blocks.append((cursor, block_end))
        cursor = block_end
    if len(blocks) < 2:
        return False

    for block_start, block_end in blocks:
        block_words = [
            word
            for word in words
            if word.end > block_start + 0.01 and word.start < block_end - 0.01
        ]
        if not block_words:
            return False
        span = max(0.5, block_end - block_start)
        text = join_words(block_words)
        density = count_words(text) / span
        if density < 1.8:
            return False
        editorial_value, reward_labels, _ = score_editorial_hook(text)
        has_signal = bool(
            editorial_value > 0
            or reward_labels
            or TENSION_CUE_RE.search(text)
            or QUESTION_RE.search(text)
            or re.search(r"\d", text)
        )
        if not has_signal:
            return False
    return True


def score_clip_shape(start, end, window_words, body_text):
    score = 0.0
    labels = []
    duration = end - start
    if TARGET_MIN_DURATION <= duration <= TARGET_MAX_DURATION:
        score += 1.0
        labels.append("length")
    elif duration > LONG_DURATION_CUTOFF:
        if has_sustained_tension(start, end, window_words):
            score -= 0.25
            labels.append("long_tension")
        else:
            score -= 3.0
            labels.append("long_flat")
    elif duration > 40.0:
        score -= 0.35
        labels.append("long")
    elif duration > TARGET_MAX_DURATION:
        score -= 0.10
        labels.append("slightly_long")
    if window_words:
        last_text = window_words[-1].text
        last_token = last_text.strip(" \t\n\"'')]}\u00bb\u201d\u2019")
        if ends_sentence(last_text):
            score += 0.5
            labels.append("clean_end")
        elif last_token and DANGLING_END_RE.match(last_token):
            score -= 0.75
            labels.append("dangling_end")
    hygiene_hits = min(len(CLIP_HYGIENE_PENALTY_RE.findall(body_text)), 2)
    if hygiene_hits:
        score -= 1.0 * hygiene_hits
        labels.append("hygiene" if hygiene_hits == 1 else "hygienex%d" % hygiene_hits)
    return score, labels


def score_editorial_hook(hook_text):
    text = normalize_whitespace(hook_text)
    if not text:
        return 0.0, [], []
    reward = 0.0
    reward_labels = []
    for label, pattern, weight in EDITORIAL_REWARD_PATTERNS:
        hits = min(len(pattern.findall(text)), 2)
        if hits:
            reward += weight * hits
            reward_labels.append(label if hits == 1 else "%sx%d" % (label, hits))
    penalty = 0.0
    penalty_labels = []
    for label, pattern, weight in EDITORIAL_PENALTY_PATTERNS:
        hits = min(len(pattern.findall(text)), 2)
        if hits:
            penalty += weight * hits
            penalty_labels.append(label if hits == 1 else "%sx%d" % (label, hits))
    reward = min(reward, 5.0)
    penalty = min(penalty, 5.0)
    return reward - penalty, reward_labels, penalty_labels


def score_candidate_words(start, end, window_words):
    duration = end - start
    transcript = join_words(window_words)
    word_count = count_words(transcript)
    density = word_count / duration if duration > 0 else 0.0

    if 2.2 <= density <= 3.5:
        density_score = 3.0
    elif density < 2.2:
        density_score = max(-3.0, 3.0 - (2.2 - density) * 2.5)
    else:
        density_score = max(-2.0, 3.0 - (density - 3.5) * 2.0)

    hook_words = [
        word
        for word in window_words
        if word.end > start and word.start < start + 5.0
    ]
    hook_text = join_words(hook_words)
    hook_lower = hook_text.lower()

    hook_score = 0.0
    has_question = looks_like_question(hook_text)
    if has_question:
        hook_score += 1.5
    has_digit = bool(re.search(r"\d", hook_text))
    if has_digit:
        hook_score += 1.0
    if "%" in hook_text:
        hook_score += 0.5
    if "$" in hook_text:
        hook_score += 0.75
    keyword_hits = {
        match.group(0).lower()
        for match in HOOK_KEYWORD_RE.finditer(hook_lower)
    }
    hook_score += 1.0 * len(keyword_hits)
    has_trigger = bool(HOOK_TRIGGER_RE.search(hook_lower))
    if has_trigger:
        hook_score += 0.5
    hook_score = min(hook_score, 7.0)

    hook_word_count = count_words(hook_text)
    hook_density = hook_word_count / 5.0
    if hook_word_count == 0:
        intro_penalty = -3.0
    elif hook_density < 1.5:
        intro_penalty = -1.5
    elif hook_density < 2.0:
        intro_penalty = -0.5
    else:
        intro_penalty = 0.0

    setup_prefix_text, setup_tokens = setup_tokens_text(hook_words[:12])
    if setup_tokens and SETUP_PREFIX_RE.match(setup_prefix_text):
        intro_penalty -= 1.25

    editorial_score, reward_labels, _ = score_editorial_hook(hook_text)
    if not (
        has_question
        or has_digit
        or keyword_hits
        or has_trigger
        or editorial_score > 0
        or reward_labels
    ):
        intro_penalty -= 0.75

    body_words = [word for word in window_words if word.start >= start + 5.0]
    shape_score, _ = score_clip_shape(
        start, end, window_words, join_words(body_words)
    )

    total_score = (
        hook_score
        + density_score
        + intro_penalty
        + editorial_score
        + shape_score
    )
    return {
        "score": total_score,
        "transcript": transcript,
        "hook_text": hook_text,
        "word_count": word_count,
        "density": density,
        "hook_score": hook_score,
        "density_score": density_score,
        "intro_penalty": intro_penalty,
        "editorial_score": editorial_score,
        "shape_score": shape_score,
    }


def build_candidate_from_words(start, end, window_words):
    start = float(start)
    end = float(end)
    if end <= start or not window_words:
        return None
    trimmed_start, trimmed_words = trim_leading_setup(start, window_words)
    if trimmed_words and trimmed_start > start and trimmed_start < end - 0.01:
        start = trimmed_start
        window_words = trimmed_words
    trigger_start, trigger_words = trim_to_nearby_trigger(start, window_words)
    if trigger_words and trigger_start > start and trigger_start < end - 0.01:
        start = trigger_start
        window_words = trigger_words
    metrics = score_candidate_words(start, end, window_words)
    if metrics["word_count"] == 0:
        return None
    return ClipCandidate(
        start=start,
        end=end,
        score=metrics["score"],
        transcript=metrics["transcript"],
        hook_text=metrics["hook_text"],
        word_count=metrics["word_count"],
        density=metrics["density"],
        hook_score=metrics["hook_score"],
        density_score=metrics["density_score"],
        intro_penalty=metrics["intro_penalty"],
        editorial_score=metrics["editorial_score"],
        shape_score=metrics["shape_score"],
    )


def build_candidate_from_range(start, end, all_words):
    window_words = words_in_window(all_words, start, end)
    return build_candidate_from_words(start, end, window_words)


def overlap_ratio(first, second):
    overlap = max(
        0.0,
        min(first.end, second.end) - max(first.start, second.start),
    )
    shorter = min(first.duration, second.duration)
    if shorter <= 0:
        return 0.0
    return overlap / shorter


def select_top_candidates(candidates, limit, min_score=0.0):
    ranked = sorted(candidates, key=lambda clip: (-clip.score, clip.start, clip.end))
    if min_score > 0:
        passing = [clip for clip in ranked if clip.score >= min_score]
        if len(passing) != len(ranked):
            LOG.info(
                "Rejected %d of %d candidate(s) below MIN_CLIP_SCORE=%.2f.",
                len(ranked) - len(passing),
                len(ranked),
                min_score,
            )
        ranked = passing
    selected = []
    for candidate in ranked:
        if any(overlap_ratio(candidate, chosen) > 0.2 for chosen in selected):
            continue
        selected.append(candidate)
        if limit and len(selected) >= limit:
            break
    return selected


def log_candidate_scores(candidates, selected):
    ranked = sorted(candidates, key=lambda clip: (-clip.score, clip.start, clip.end))
    LOG.info("Scored %d candidate clip(s). Top candidates:", len(candidates))
    for rank, clip in enumerate(ranked[:5], start=1):
        LOG.info(
            "  #%d %.2f-%.2fs score=%.2f hook=%.2f density=%.2f intro=%.2f editorial=%.2f shape=%.2f wps=%.2f words=%d",
            rank,
            clip.start,
            clip.end,
            clip.score,
            clip.hook_score,
            clip.density_score,
            clip.intro_penalty,
            clip.editorial_score,
            clip.shape_score,
            clip.density,
            clip.word_count,
        )
    summary = ", ".join(
        "%.2f-%.2fs score=%.2f" % (clip.start, clip.end, clip.score)
        for clip in selected
    )
    LOG.info("Selected %d clip(s): %s", len(selected), summary or "none")


def find_clips_with_clipsai(video_path, config):
    from clipsai import ClipFinder, Transcriber

    LOG.info("Transcribing with ClipsAI and WhisperX. This is the slow path.")
    transcriber = Transcriber()
    transcription = transcriber.transcribe(audio_file_path=str(video_path))
    words = words_from_transcription(transcription)
    LOG.info("WhisperX transcription returned %d words.", len(words))

    clip_finder = ClipFinder(
        min_clip_duration=max(1, int(math.ceil(config.min_dur))),
        max_clip_duration=max(1, int(math.floor(config.max_dur))),
    )
    raw_clips = clip_finder.find_clips(transcription=transcription) or []

    candidates = []
    seen = set()
    for clip in raw_clips:
        try:
            start = float(clip.start_time)
            end = float(clip.end_time)
        except (AttributeError, TypeError, ValueError):
            continue
        duration = end - start
        if duration < config.min_dur - 1e-6 or duration > config.max_dur + 1e-6:
            continue
        key = (round(start, 1), round(end, 1))
        if key in seen:
            continue
        candidate = build_candidate_from_range(start, end, words)
        if candidate is None:
            continue
        if candidate.duration + 1e-6 < config.min_dur:
            continue
        if candidate.duration > config.max_dur + 1e-6:
            continue
        seen.add(key)
        candidates.append(candidate)

    if not candidates and words:
        LOG.warning(
            "ClipsAI returned no usable clips. Building candidates from "
            "WhisperX word timestamps instead."
        )
        candidates = build_caption_candidates(words, config)

    LOG.info(
        "ClipsAI returned %d raw clips and %d usable candidates.",
        len(raw_clips),
        len(candidates),
    )
    selected = select_top_candidates(
        candidates, config.max_clips_per_source, config.min_clip_score
    )
    log_candidate_scores(candidates, selected)
    return selected, words


def split_into_phrases(words, max_phrase_words=18, pause_threshold=0.35):
    phrases = []
    current = []
    for word in words:
        if current:
            gap = word.start - current[-1].end
            if (
                gap >= pause_threshold
                or len(current) >= max_phrase_words
                or ends_sentence(current[-1].text)
            ):
                phrases.append(current)
                current = []
        current.append(word)
    if current:
        phrases.append(current)
    return phrases


def build_caption_candidates(words, config):
    phrases = split_into_phrases(words)
    if not phrases:
        return []

    phrase_ranges = []
    cursor = 0
    for phrase in phrases:
        phrase_ranges.append((cursor, cursor + len(phrase) - 1))
        cursor += len(phrase)

    starts = set()
    for (phrase_start, phrase_end), phrase in zip(phrase_ranges, phrases):
        starts.add(phrase_start)
        trim_words = leading_setup_word_count(phrase)
        if trim_words > 0 and phrase_start + trim_words <= phrase_end:
            starts.add(phrase_start + trim_words)
        for offset in range(len(phrase)):
            snippet = join_words(phrase[offset:offset + 5])
            if HOOK_START_RE.match(snippet):
                starts.add(phrase_start + offset)

    candidates = []
    for start_index in sorted(starts):
        if start_index >= len(words):
            continue
        start = words[start_index].start
        for phrase_start, phrase_end in phrase_ranges:
            if phrase_end < start_index:
                continue
            end = words[phrase_end].end
            duration = end - start
            if duration > config.max_dur + 1e-6:
                break
            if duration + 1e-6 < config.min_dur:
                continue
            window = words[start_index:phrase_end + 1]
            candidate = build_candidate_from_words(start, end, window)
            if candidate is None:
                continue
            if candidate.duration + 1e-6 < config.min_dur:
                continue
            if candidate.duration > config.max_dur + 1e-6:
                continue
            candidates.append(candidate)
    return candidates


def find_clips_from_captions(video, config):
    caption_path = download_auto_captions(video)
    if caption_path is None:
        return [], []

    words = read_vtt_words(caption_path)
    if not words:
        LOG.warning("No usable caption words found for %s", video.video_id)
        return [], []

    LOG.info("Parsed %d caption words for %s.", len(words), video.video_id)
    candidates = build_caption_candidates(words, config)
    LOG.info("Built %d candidate clip(s) from captions.", len(candidates))
    selected = select_top_candidates(
        candidates, config.max_clips_per_source, config.min_clip_score
    )
    log_candidate_scores(candidates, selected)
    return selected, words


def truncate_at_word(text, max_chars):
    text = normalize_whitespace(text)
    if len(text) <= max_chars:
        return text
    cut = text[:max_chars].rstrip()
    if " " in cut:
        word_cut = cut.rsplit(" ", 1)[0].rstrip()
        if word_cut:
            cut = word_cut
    return cut


def clean_hook_text(text):
    hook = normalize_whitespace(text)
    hook = re.sub(r"^[>\u00bb]+\s*", "", hook)
    hook = normalize_whitespace(FILLER_REMOVAL_RE.sub(" ", hook))
    for _ in range(3):
        reduced = re.sub(r"(?i)\b([a-z']+)(?:\s+\1\b)+", r"\1", hook)
        if reduced == hook:
            break
        hook = reduced
    hook = normalize_whitespace(hook)
    hook = re.sub(r"\s+([,.;:!?])", r"\1", hook)
    hook = re.sub(r"([,.;:!?])(?:\s*\1)+", r"\1", hook)
    for _ in range(5):
        stripped = LEADING_FILLER_RE.sub("", hook).strip()
        if stripped == hook:
            break
        hook = stripped
    hook = hook.lstrip(",;:- >")
    if hook:
        hook = hook[0].upper() + hook[1:]
    return hook


def score_hook_sentence(sentence, index):
    cleaned = clean_hook_text(sentence)
    word_count = count_words(cleaned)
    if word_count < 4:
        return -10.0, cleaned
    editorial_score, reward_labels, penalty_labels = score_editorial_hook(cleaned)
    lower = cleaned.lower()
    score = editorial_score
    if looks_like_question(cleaned):
        score += 1.75
    if HOOK_TRIGGER_RE.search(lower):
        score += 1.5
    if HOOK_START_RE.match(lower.lstrip(" \"'(\u201c\u2018")):
        score += 1.0
    if re.search(r"\d", cleaned):
        score += 0.75
    if "%" in cleaned or "$" in cleaned:
        score += 0.4
    if 6 <= word_count <= 18:
        score += 0.5
    elif word_count > 22:
        score -= 0.75
    elif word_count < 5:
        score -= 0.75
    if reward_labels:
        score += 0.5
    if penalty_labels:
        score -= 0.5
    tokens = [
        strip_token_punct(token).lower()
        for token in cleaned.split()
        if strip_token_punct(token)
    ]
    if tokens and SETUP_PREFIX_RE.match(" ".join(tokens)):
        score -= 1.5
    if TITLE_WEAK_OPENERS_RE.match(cleaned):
        score -= 1.25
    if cleaned.startswith(">>"):
        score -= 1.0
    score -= 0.2 * index
    return score, cleaned


def split_title_sentences(text):
    sentences = [
        match.group(0).strip()
        for match in SENTENCE_RE.finditer(text)
        if match.group(0).strip()
    ]
    if len(sentences) == 1 and count_words(sentences[0]) > 24:
        pieces = [
            piece.strip()
            for piece in re.split(r"[,;:]+", sentences[0])
            if piece.strip()
        ]
        if len(pieces) > 1:
            combined = []
            current = ""
            for piece in pieces:
                proposal = (current + " " + piece).strip()
                if count_words(proposal) > 20 and current:
                    combined.append(current)
                    current = piece
                else:
                    current = proposal
            if current:
                combined.append(current)
            sentences = combined
        else:
            sentences = [truncate_at_word(sentences[0], 160)]
    return sentences


def extract_hook_line(transcript):
    text = normalize_whitespace(transcript)
    if not text:
        return "Watch this"

    sentences = split_title_sentences(text)
    best_hook = ""
    best_score = -1e9
    for index, sentence in enumerate(sentences[:12]):
        score, cleaned = score_hook_sentence(sentence, index)
        if score > best_score:
            best_score = score
            best_hook = cleaned

    if not best_hook or count_words(best_hook) < 4:
        for sentence in sentences:
            cleaned = clean_hook_text(sentence)
            if count_words(cleaned) >= 5:
                best_hook = cleaned
                break

    if not best_hook or count_words(best_hook) < 4:
        best_hook = clean_hook_text(" ".join(text.split()[:14]))

    if len(best_hook) > 180:
        best_hook = truncate_at_word(best_hook, 180)
    return best_hook or "Watch this"


def truncate_title(text, max_chars):
    text = normalize_whitespace(text)
    if len(text) <= max_chars:
        return text
    window = text[:max_chars + 1]
    best_cut = -1
    for index, char in enumerate(window[:max_chars]):
        if char in ",;:?!.":
            cut = window[:index + 1].rstrip()
            if count_words(cut) >= 4 and len(cut) >= int(max_chars * 0.3):
                best_cut = index
    if best_cut > 0:
        cut = window[:best_cut + 1].rstrip()
        if count_words(cut) >= 4:
            return cut
    cut = text[:max_chars].rstrip()
    if " " in cut:
        cut = cut.rsplit(" ", 1)[0].rstrip()
    return cut


def clean_title_end(text):
    base = normalize_whitespace(text)
    for _ in range(8):
        updated = TITLE_TRAILING_DROP_RE.sub("", base).rstrip(" .,;:-")
        if updated == base:
            break
        base = updated
    return base.rstrip(" .,;:-")


def make_title_base(hook_line):
    base = normalize_whitespace(hook_line)
    base = re.sub(r"(?i)(?:\s*#shorts)+\s*$", "", base).strip()
    base = clean_hook_text(base)
    base = truncate_title(base, TITLE_BASE_LIMIT)
    base = clean_title_end(base)
    if len(base) > TITLE_BASE_LIMIT:
        base = clean_title_end(truncate_title(base, TITLE_BASE_LIMIT))
    if not base:
        base = "Watch this"
    if base[0].islower():
        base = base[0].upper() + base[1:]
    return base


def build_title(hook_line):
    title = make_title_base(hook_line) + SHORTS_SUFFIX
    return title


HOOK_LABEL_REASONS = {
    "story": "opens inside a story scene",
    "imagination": "invites the viewer to imagine",
    "curiosity": "opens a curiosity gap",
    "named_subject": "names a concrete person or company",
    "authority": "cites a credible authority",
    "discovery": "leads with a discovery",
}


def describe_hook(candidate, hook_line):
    reasons = []
    opening = normalize_whitespace(candidate.hook_text or hook_line)
    _, reward_labels, penalty_labels = score_editorial_hook(opening)
    if not reward_labels and hook_line:
        _, reward_labels, penalty_labels = score_editorial_hook(hook_line)
    for label in reward_labels:
        key = label.split("x", 1)[0]
        reason = HOOK_LABEL_REASONS.get(key)
        if reason and reason not in reasons:
            reasons.append(reason)
        if len(reasons) >= 3:
            break
    lower = opening.lower()
    if looks_like_question(opening):
        reasons.append("asks a direct question")
    if re.search(r"\d", opening):
        reasons.append("uses a concrete number")
    if HOOK_TRIGGER_RE.search(lower) and not any("curiosity" in item for item in reasons):
        reasons.append("starts on a tension trigger")
    duration = candidate.duration
    if TARGET_MIN_DURATION <= duration <= TARGET_MAX_DURATION:
        reasons.append("fits the 20 to 35 second retention window")
    elif duration > LONG_DURATION_CUTOFF:
        reasons.append("runs long but continuous tension earns the extra time")
    else:
        reasons.append("stays tight enough to hold pace")
    transcript = candidate.transcript.rstrip()
    if transcript and transcript[-1] in ".!?\u3002\uff01\uff1f":
        reasons.append("ends on a complete thought")
    if penalty_labels:
        reasons.append("avoids setup and promo filler")
    if not reasons:
        reasons.append("starts quickly and lands a clear point")
    return "; ".join(reasons[:5])


def pick_hashtags(transcript):
    tokens = [
        match.group(0).lower().replace("'", "").replace("\u2019", "")
        for match in re.finditer(r"[A-Za-z][A-Za-z0-9_']{2,}", transcript or "")
    ]
    counts = Counter()
    first_seen = {}
    for index, token in enumerate(tokens):
        if len(token) < 3 or len(token) > 24:
            continue
        if token in STOPWORDS:
            continue
        if token in {"shorts", "short", "video", "youtube", "subscribe", "like", "comment"}:
            continue
        counts[token] += 1
        first_seen.setdefault(token, index)

    ranked = sorted(counts, key=lambda token: (-counts[token], first_seen[token]))
    tags = []
    for token in ranked:
        tags.append(token)
        if len(tags) == 3:
            break

    for fallback in FALLBACK_HASHTAGS:
        if len(tags) == 3:
            break
        if fallback not in tags:
            tags.append(fallback)
    return tags[:3]


def build_description(candidate, hook_line, video, config):
    lines = [hook_line, ""]

    cta_parts = [
        part for part in (config.cta_text, config.affiliate_url) if part
    ]
    if cta_parts:
        lines.append(" ".join(cta_parts))
        lines.append("")

    lines.append("Source: %s" % video.url)
    lines.append("")
    lines.append(" ".join("#" + tag for tag in pick_hashtags(candidate.transcript)))
    return "\n".join(lines).strip()


def ass_timestamp(seconds):
    centiseconds = max(0, int(round(float(seconds) * 100)))
    hours = centiseconds // 360000
    centiseconds %= 360000
    minutes = centiseconds // 6000
    centiseconds %= 6000
    secs = centiseconds // 100
    fraction = centiseconds % 100
    return "%d:%02d:%02d.%02d" % (hours, minutes, secs, fraction)


def escape_ass_text(text):
    return (
        str(text)
        .replace("\\", "\\\\")
        .replace("{", "\\{")
        .replace("}", "\\}")
        .replace("\n", " ")
    )


def build_caption_chunks(
    window_words,
    clip_start,
    clip_end,
    max_words=CAPTION_MAX_WORDS,
    max_chars=CAPTION_MAX_CHARS,
    max_duration=CAPTION_MAX_DURATION,
):
    duration = max(0.0, clip_end - clip_start)
    relative_words = []
    for word in window_words:
        start = max(0.0, word.start - clip_start)
        end = min(duration, word.end - clip_start)
        text = normalize_whitespace(word.text)
        if not text or start >= duration:
            continue
        if end <= start:
            end = min(duration, start + 0.12)
        if end <= start:
            end = start + 0.05
        relative_words.append(TimedWord(start=start, end=end, text=text))

    chunks = []
    current = []

    def flush():
        nonlocal current
        if current:
            chunks.append(current)
            current = []

    for word in relative_words:
        if current:
            gap = word.start - current[-1].end
            candidate_words = current + [word]
            candidate_text = " ".join(item.text for item in candidate_words)
            too_long = len(candidate_text) > max_chars
            too_many = len(candidate_words) > max_words
            too_slow = (
                candidate_words[-1].end - candidate_words[0].start
            ) > max_duration
            if gap > 0.55 or too_long or too_many or too_slow:
                flush()
        current.append(word)
        if ends_sentence(word.text) and (
            len(current) >= 2 or word.end - word.start >= 0.5
        ):
            flush()
    flush()

    events = []
    for chunk in chunks:
        start = chunk[0].start
        end = chunk[-1].end
        if end - start < 0.45:
            end = min(duration, start + 0.45)
        if end <= start:
            end = min(duration, start + 0.2)
        if end <= start:
            continue
        text = " ".join(word.text for word in chunk).strip()
        if text:
            events.append((start, end, text))

    for index in range(1, len(events)):
        prev_start, prev_end, prev_text = events[index - 1]
        current_start, current_end, current_text = events[index]
        if current_start < prev_end - 0.01:
            trimmed_end = max(prev_start + 0.2, current_start - 0.01)
            events[index - 1] = (prev_start, trimmed_end, prev_text)
    return events


ASS_HEADER = """[Script Info]
ScriptType: v4.00+
PlayResX: 1080
PlayResY: 1920
WrapStyle: 0
ScaledBorderAndShadow: yes
YCbCr Matrix: TV.709

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,DejaVu Sans,74,&H00FFFFFF,&H0000FFFF,&H00000000,&H80000000,-1,0,0,0,100,100,0,0,1,8,2,2,70,230,540,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
"""


def build_original_timeline(window_words, clip_start, clip_end):
    duration = max(0.0, clip_end - clip_start)
    if duration <= 0:
        return None
    timeline_words = []
    for word in sorted(window_words, key=lambda item: (item.start, item.end)):
        if word.end <= clip_start + 0.005 or word.start >= clip_end - 0.005:
            continue
        start = max(0.0, word.start - clip_start)
        end = min(duration, word.end - clip_start)
        text = normalize_whitespace(word.text)
        if not text or start >= duration:
            continue
        if end <= start:
            end = min(duration, start + 0.08)
        if end <= start:
            start = max(0.0, end - 0.05)
        timeline_words.append(
            TimedWord(
                start=round(start, 3),
                end=round(end, 3),
                text=text,
            )
        )
    return PacingTimeline(
        segments=[(round(clip_start, 3), round(clip_end, 3))],
        words=timeline_words,
        duration=round(duration, 3),
        tightened=False,
    )


def build_tight_timeline(
    window_words,
    clip_start,
    clip_end,
    min_duration=None,
    max_gap=MAX_PAUSE_GAP,
    pause_threshold=PAUSE_CUT_THRESHOLD,
):
    clamped = []
    for word in sorted(window_words, key=lambda item: (item.start, item.end)):
        if word.end <= clip_start + 0.005 or word.start >= clip_end - 0.005:
            continue
        start = max(clip_start, word.start)
        end = min(clip_end, word.end)
        text = normalize_whitespace(word.text)
        if not text or NON_SPEECH_RE.match(text):
            continue
        if end <= start:
            end = min(clip_end, start + 0.08)
        if end <= start:
            continue
        clamped.append(TimedWord(start=start, end=end, text=text))
    if not clamped:
        return None

    kept = []
    removed_fillers = 0
    for word in clamped:
        if is_filler_word(word.text):
            removed_fillers += 1
            continue
        kept.append(word)
    if not kept:
        kept = clamped

    segments = []
    removed_pauses = 0
    current_start = max(clip_start, kept[0].start - 0.05)
    current_word_end = kept[0].end

    for word in kept[1:]:
        gap = word.start - current_word_end
        if gap > max_gap:
            if gap > pause_threshold:
                removed_pauses += 1
            segment_end = min(clip_end, current_word_end + SEGMENT_PAD)
            if segment_end - current_start >= MIN_SEGMENT_DURATION:
                segments.append((current_start, segment_end))
            current_start = max(clip_start, word.start - SEGMENT_PAD)
        current_word_end = word.end

    tail_end = min(clip_end, current_word_end + SEGMENT_PAD)
    if tail_end - current_start >= MIN_SEGMENT_DURATION:
        segments.append((current_start, tail_end))
    if not segments:
        return None

    rounded_segments = []
    for segment_start, segment_end in segments:
        segment_start = max(clip_start, round(segment_start, 3))
        segment_end = min(clip_end, round(segment_end, 3))
        if segment_end > segment_start + 0.01:
            if rounded_segments and segment_start <= rounded_segments[-1][1] + 0.01:
                rounded_segments[-1] = (
                    rounded_segments[-1][0],
                    max(rounded_segments[-1][1], segment_end),
                )
            else:
                rounded_segments.append((segment_start, segment_end))
    if not rounded_segments:
        return None

    duration = sum(end - start for start, end in rounded_segments)
    if min_duration is not None and duration + 1e-6 < min_duration:
        return None

    timeline_words = []
    segment_index = 0
    out_cursor = 0.0
    for word in kept:
        while (
            segment_index < len(rounded_segments)
            and word.start > rounded_segments[segment_index][1] + 0.001
        ):
            out_cursor += (
                rounded_segments[segment_index][1]
                - rounded_segments[segment_index][0]
            )
            segment_index += 1
        if segment_index >= len(rounded_segments):
            break
        segment_start, segment_end = rounded_segments[segment_index]
        if word.end < segment_start - 0.001:
            continue
        out_start = out_cursor + max(0.0, word.start - segment_start)
        out_end = out_cursor + min(segment_end - segment_start, word.end - segment_start)
        if out_end <= out_start:
            out_end = out_start + 0.05
        timeline_words.append(
            TimedWord(
                start=round(out_start, 3),
                end=round(out_end, 3),
                text=word.text,
            )
        )

    return PacingTimeline(
        segments=rounded_segments,
        words=timeline_words,
        duration=round(duration, 3),
        removed_fillers=removed_fillers,
        removed_pauses=removed_pauses,
        tightened=True,
    )


def map_source_time_to_output(source_time, segments):
    out_cursor = 0.0
    for segment_start, segment_end in segments:
        length = segment_end - segment_start
        if source_time <= segment_start:
            return out_cursor
        if source_time <= segment_end:
            return out_cursor + (source_time - segment_start)
        out_cursor += length
    return out_cursor


def write_ass_file(window_words, clip_start, clip_end, path):
    events = build_caption_chunks(window_words, clip_start, clip_end)
    if not events:
        return False

    lines = [ASS_HEADER.rstrip("\n")]
    for start, end, text in events:
        lines.append(
            "Dialogue: 0,%s,%s,Default,,0,0,0,,%s"
            % (
                ass_timestamp(start),
                ass_timestamp(end),
                escape_ass_text(text),
            )
        )
    Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return True


_FACE_CASCADE = None
_FACE_TRACK_WARNED = False


def get_face_cascade():
    global _FACE_CASCADE, _FACE_TRACK_WARNED
    if cv2 is None:
        if not _FACE_TRACK_WARNED:
            LOG.info(
                "OpenCV is not available. Using centered static vertical crop."
            )
            _FACE_TRACK_WARNED = True
        return None
    if _FACE_CASCADE is None:
        try:
            cascade_path = (
                cv2.data.haarcascades + "haarcascade_frontalface_default.xml"
            )
            _FACE_CASCADE = cv2.CascadeClassifier(cascade_path)
        except Exception:
            _FACE_CASCADE = False
    if not _FACE_CASCADE:
        if not _FACE_TRACK_WARNED:
            LOG.info("Face detector could not load. Using centered static crop.")
            _FACE_TRACK_WARNED = True
        return None
    try:
        if _FACE_CASCADE.empty():
            return None
    except Exception:
        return None
    return _FACE_CASCADE


def detect_face_track(video_path, clip_start, clip_end, sample_fps=1.0):
    cascade = get_face_cascade()
    if cascade is None:
        return []
    frames_dir = None
    samples = []
    try:
        if not WORK_DIR.exists():
            WORK_DIR.mkdir(parents=True, exist_ok=True)
        frames_dir = Path(tempfile.mkdtemp(prefix="faces_", dir=str(WORK_DIR)))
        duration = max(0.25, clip_end - clip_start)
        pattern = str(frames_dir / "frame_%04d.jpg")
        command = [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-ss",
            "%.3f" % clip_start,
            "-i",
            str(video_path),
            "-t",
            "%.3f" % duration,
            "-vf",
            "fps=%.2f,scale='min(640,iw)':-2" % sample_fps,
            "-q:v",
            "3",
            "-start_number",
            "0",
            pattern,
        ]
        completed = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        if completed.returncode != 0:
            LOG.debug(
                "Could not sample face frames: %s",
                (completed.stdout or "")[-300:],
            )
            return []
        frames = sorted(frames_dir.glob("frame_*.jpg"))
        last_center = None
        for index, frame_path in enumerate(frames):
            frame = cv2.imread(str(frame_path))
            if frame is None:
                continue
            height, width = frame.shape[:2]
            if width <= 0 or height <= 0:
                continue
            gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
            min_face = max(24, int(width * 0.07))
            faces = cascade.detectMultiScale(
                gray,
                scaleFactor=1.1,
                minNeighbors=5,
                minSize=(min_face, min_face),
            )
            if len(faces) == 0:
                continue
            candidates = [
                (x_pos + face_w / 2.0, face_w * face_h)
                for x_pos, y_pos, face_w, face_h in faces
            ]
            chosen = None
            if last_center is not None:
                near = [
                    item
                    for item in candidates
                    if abs(item[0] - last_center) <= width * 0.4
                ]
                if near:
                    chosen = min(
                        near, key=lambda item: abs(item[0] - last_center)
                    )
            if chosen is None:
                chosen = max(candidates, key=lambda item: item[1])
            last_center = chosen[0]
            ratio = min(1.0, max(0.0, chosen[0] / float(width)))
            sample_time = clip_start + index / float(sample_fps)
            if sample_time <= clip_end + 0.25:
                samples.append((sample_time, ratio))
    except Exception:
        LOG.debug("Face tracking failed for %s", video_path, exc_info=True)
        return samples
    finally:
        if frames_dir is not None:
            shutil.rmtree(frames_dir, ignore_errors=True)
    return samples


def simplify_track(points, epsilon):
    if len(points) <= 2:
        return list(points)

    def recurse(segment):
        if len(segment) <= 2:
            return list(segment)
        start_point = segment[0]
        end_point = segment[-1]
        t0, x0 = start_point
        t1, x1 = end_point
        max_deviation = -1.0
        split_index = 0
        for index in range(1, len(segment) - 1):
            point_t, point_x = segment[index]
            if t1 == t0:
                expected = x0
            else:
                expected = x0 + (x1 - x0) * (point_t - t0) / (t1 - t0)
            deviation = abs(point_x - expected)
            if deviation > max_deviation:
                max_deviation = deviation
                split_index = index
        if max_deviation > epsilon:
            left = recurse(segment[: split_index + 1])
            right = recurse(segment[split_index:])
            return left[:-1] + right
        return [start_point, end_point]

    return recurse(points)


def build_crop_x_expression(keyframes, max_x):
    if not keyframes or max_x <= 0:
        return None
    cleaned = []
    for point_t, point_x in keyframes:
        clamped = min(max(0.0, float(point_x)), max_x)
        if cleaned and abs(point_t - cleaned[-1][0]) < 0.01:
            cleaned[-1] = (point_t, clamped)
        else:
            cleaned.append((point_t, clamped))
    if not cleaned:
        return None
    if max(abs(point_x - cleaned[0][1]) for _, point_x in cleaned) < 1.5:
        return "%.1f" % cleaned[0][1]
    expr = "%.1f" % cleaned[-1][1]
    for index in range(len(cleaned) - 2, -1, -1):
        t0, x0 = cleaned[index]
        t1, x1 = cleaned[index + 1]
        span = t1 - t0
        if span <= 0.001:
            continue
        linear = "%.1f+(%.1f)*(t-%.3f)/%.3f" % (x0, x1 - x0, t0, span)
        expr = "if(lt(t,%.3f),%s,%s)" % (t1, linear, expr)
    return "max(0,min(%.1f,%s))" % (max_x, expr)


def probe_video_size(path):
    try:
        output = subprocess.check_output(
            [
                "ffprobe",
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-show_entries",
                "stream=width,height",
                "-of",
                "csv=s=x:p=0",
                str(path),
            ],
            text=True,
        ).strip()
        width_text, height_text = output.splitlines()[0].lower().split("x")
        return int(width_text), int(height_text)
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        return 0, 0


def build_crop_filter(
    source_path,
    clip_start,
    clip_end,
    segments,
    output_duration,
    config,
):
    static_filter = (
        "crop=w='min(iw,ih*9/16)':h='min(ih,iw*16/9)'"
    )
    if config is None or not config.face_tracking:
        return static_filter, False
    width, height = probe_video_size(source_path)
    if width <= 0 or height <= 0:
        return static_filter, False
    crop_width = min(float(width), float(height) * 9.0 / 16.0)
    crop_height = min(float(height), float(width) * 16.0 / 9.0)
    max_x = max(0.0, float(width) - crop_width)
    if max_x < 1.0:
        return static_filter, False

    samples = detect_face_track(source_path, clip_start, clip_end)
    if not samples:
        LOG.info("No face detected in clip range. Using centered static crop.")
        return static_filter, False

    mapped = []
    for source_time, center_ratio in samples:
        output_time = map_source_time_to_output(
            min(max(source_time, clip_start), clip_end),
            segments,
        )
        if output_time < -0.01 or output_time > output_duration + 0.01:
            continue
        target_center = center_ratio * float(width)
        crop_left = min(max(0.0, target_center - crop_width / 2.0), max_x)
        mapped.append(
            (min(max(0.0, output_time), output_duration), crop_left)
        )
    if not mapped:
        return static_filter, False
    mapped.sort(key=lambda item: item[0])

    # Collapse duplicate timestamps before smoothing.
    collapsed = []
    for point_t, point_x in mapped:
        if collapsed and abs(point_t - collapsed[-1][0]) < 0.05:
            collapsed[-1] = (
                point_t,
                (collapsed[-1][1] + point_x) / 2.0,
            )
        else:
            collapsed.append((point_t, point_x))

    smooth = []
    for index, (point_t, point_x) in enumerate(collapsed):
        values = []
        for other_index, (other_t, other_x) in enumerate(collapsed):
            if abs(other_t - point_t) <= 1.5:
                values.append(other_x)
        if values:
            smooth.append((point_t, sum(values) / len(values)))
        else:
            smooth.append((point_t, point_x))

    if smooth[0][0] > 0.05:
        smooth.insert(0, (0.0, smooth[0][1]))
    else:
        smooth[0] = (0.0, smooth[0][1])
    if smooth[-1][0] < output_duration - 0.05:
        smooth.append((output_duration, smooth[-1][1]))
    else:
        smooth[-1] = (output_duration, smooth[-1][1])

    epsilon = max(4.0, max_x * 0.025)
    keyframes = simplify_track(smooth, epsilon)
    while len(keyframes) > 14:
        epsilon *= 1.5
        keyframes = simplify_track(smooth, epsilon)
    expression = build_crop_x_expression(keyframes, max_x)
    if not expression:
        return static_filter, False
    tracked_filter = (
        "crop=w='min(iw,ih*9/16)':h='min(ih,iw*16/9)':x='%s'"
        % expression
    )
    LOG.info(
        "Face tracking found %d sample(s), using %d keyframe(s).",
        len(samples),
        len(keyframes),
    )
    return tracked_filter, True


def build_segment_filter_complex(
    segments,
    seek_start,
    video_filter,
    subtitle_name,
):
    count = len(segments)
    parts = []
    parts.append(
        "[0:v]split=%d%s"
        % (count, "".join("[vsrc%d]" % index for index in range(count)))
    )
    parts.append(
        "[0:a]asplit=%d%s"
        % (count, "".join("[asrc%d]" % index for index in range(count)))
    )
    for index, (segment_start, segment_end) in enumerate(segments):
        local_start = max(0.0, segment_start - seek_start)
        local_end = max(local_start + 0.01, segment_end - seek_start)
        span = max(0.01, local_end - local_start)
        parts.append(
            "[vsrc%d]trim=start=%.3f:end=%.3f,setpts=PTS-STARTPTS[v%d]"
            % (index, local_start, local_end, index)
        )
        audio_chain = (
            "[asrc%d]atrim=start=%.3f:end=%.3f,asetpts=PTS-STARTPTS"
            % (index, local_start, local_end)
        )
        if span > 0.10:
            fade = 0.015
            audio_chain += (
                ",afade=t=in:st=0:d=%.3f,afade=t=out:st=%.3f:d=%.3f"
                % (fade, max(0.0, span - fade), fade)
            )
        audio_chain += "[a%d]" % index
        parts.append(audio_chain)
    concat_inputs = "".join(
        "[v%d][a%d]" % (index, index) for index in range(count)
    )
    parts.append(
        "%sconcat=n=%d:v=1:a=1[vcat][acat]" % (concat_inputs, count)
    )
    parts.append(
        "[vcat]%s,ass=filename=%s[vout]"
        % (video_filter, subtitle_name)
    )
    return ";".join(parts)


def cut_clip(source_path, video_id, clip_index, start, end, window_words, config=None):
    duration = end - start
    output_path = WORK_DIR / ("%s_clip_%02d.mp4" % (video_id, clip_index))
    subtitle_path = WORK_DIR / ("%s_clip_%02d.ass" % (video_id, clip_index))

    timeline = None
    if config is None or config.tighten_pacing:
        min_duration = config.min_dur if config is not None else TARGET_MIN_DURATION
        timeline = build_tight_timeline(
            window_words,
            start,
            end,
            min_duration=min_duration,
        )
        if timeline is None:
            LOG.info(
                "Tightened timeline for %s clip %d fell below %.1fs. "
                "Using original timing.",
                video_id,
                clip_index,
                min_duration,
            )
    if timeline is None:
        timeline = build_original_timeline(window_words, start, end)
    if timeline is None:
        timeline = PacingTimeline(
            segments=[(round(start, 3), round(end, 3))],
            words=[],
            duration=round(duration, 3),
            tightened=False,
        )

    if timeline.tightened:
        LOG.info(
            "Tightened %s clip %d from %.2fs to %.2fs "
            "(removed %d filler(s), %d pause(s)).",
            video_id,
            clip_index,
            duration,
            timeline.duration,
            timeline.removed_fillers,
            timeline.removed_pauses,
        )

    has_subtitles = write_ass_file(
        timeline.words,
        0.0,
        timeline.duration,
        subtitle_path,
    )
    crop_filter, _ = build_crop_filter(
        source_path,
        start,
        end,
        timeline.segments,
        timeline.duration,
        config,
    )
    video_filter = crop_filter + ",scale=1080:1920"
    if has_subtitles:
        video_filter += ",ass=filename=%s" % subtitle_path.name
    else:
        LOG.warning(
            "No caption events for %s clip %d. Rendering without captions.",
            video_id,
            clip_index,
        )
    video_filter += ",format=yuv420p"

    if len(timeline.segments) == 1:
        segment_start, segment_end = timeline.segments[0]
        segment_duration = max(0.05, segment_end - segment_start)
        command = [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-ss",
            "%.3f" % segment_start,
            "-i",
            source_path.name,
            "-t",
            "%.3f" % segment_duration,
            "-vf",
            video_filter,
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "22",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
            "-movflags",
            "+faststart",
            output_path.name,
        ]
    else:
        seek_start = max(0.0, timeline.segments[0][0] - 0.25)
        seek_end = timeline.segments[-1][1] + 0.05
        filter_complex = build_segment_filter_complex(
            timeline.segments,
            seek_start,
            video_filter,
            subtitle_path.name,
        )
        command = [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-ss",
            "%.3f" % seek_start,
            "-i",
            source_path.name,
            "-t",
            "%.3f" % max(0.05, seek_end - seek_start),
            "-filter_complex",
            filter_complex,
            "-map",
            "[vout]",
            "-map",
            "[acat]",
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "22",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
            "-movflags",
            "+faststart",
            output_path.name,
        ]

    run_command(
        command,
        "Rendering clip %d for %s with burned captions"
        % (clip_index, video_id),
        cwd=WORK_DIR,
    )

    if not output_path.is_file() or output_path.stat().st_size == 0:
        raise RuntimeError("ffmpeg did not create %s" % output_path)
    return output_path


def require_env(name):
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError("Missing required environment variable: %s" % name)
    return value


def get_access_token():
    client_id = require_env("YT_CLIENT_ID")
    client_secret = require_env("YT_CLIENT_SECRET")
    refresh_token = require_env("YT_REFRESH_TOKEN")

    response = requests.post(
        TOKEN_URL,
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "grant_type": "refresh_token",
        },
        timeout=60,
    )
    if response.status_code != 200:
        raise RuntimeError(
            "OAuth token request failed (%s): %s"
            % (response.status_code, response.text[:1000])
        )
    try:
        payload = response.json()
    except ValueError as exc:
        raise RuntimeError("OAuth token response was not valid JSON.") from exc
    token = payload.get("access_token")
    if not token:
        raise RuntimeError("OAuth token response did not include an access_token.")
    LOG.info("Obtained a YouTube upload access token.")
    return token


def upload_clip(access_token, clip_path, title, description, privacy):
    file_size = clip_path.stat().st_size
    metadata = {
        "snippet": {
            "title": title,
            "description": description,
            "tags": ["shorts", "clips"],
            "categoryId": "22",
        },
        "status": {
            "privacyStatus": privacy,
            "selfDeclaredMadeForKids": False,
        },
    }
    init_headers = {
        "Authorization": "Bearer %s" % access_token,
        "Content-Type": "application/json; charset=UTF-8",
        "X-Upload-Content-Type": "video/mp4",
        "X-Upload-Content-Length": str(file_size),
    }
    init_response = requests.post(
        UPLOAD_URL,
        headers=init_headers,
        json=metadata,
        timeout=60,
    )
    if init_response.status_code not in (200, 201):
        if is_upload_limit_error(init_response.text):
            raise UploadLimitReached(
                "YouTube upload limit reached: %s" % init_response.text[:300]
            )
        raise RuntimeError(
            "YouTube upload session failed (%s): %s"
            % (init_response.status_code, init_response.text[:1000])
        )

    upload_url = init_response.headers.get("Location")
    if not upload_url:
        raise RuntimeError("YouTube did not return a resumable upload URL.")

    with clip_path.open("rb") as handle:
        response = requests.put(
            upload_url,
            data=handle,
            headers={
                "Content-Type": "video/mp4",
                "Content-Length": str(file_size),
            },
            timeout=(30, 900),
        )
    if response.status_code not in (200, 201):
        if is_upload_limit_error(response.text):
            raise UploadLimitReached(
                "YouTube upload limit reached: %s" % response.text[:300]
            )
        raise RuntimeError(
            "YouTube upload failed (%s): %s"
            % (response.status_code, response.text[:1000])
        )

    video_id = ""
    try:
        video_id = str(response.json().get("id", ""))
    except ValueError:
        pass
    return video_id


def probe_duration(path):
    try:
        output = subprocess.check_output(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=nw=1:nk=1",
                str(path),
            ],
            text=True,
        ).strip()
        return float(output)
    except (OSError, subprocess.SubprocessError, ValueError):
        LOG.warning("Could not read duration with ffprobe for %s", path)
        return 0.0


def collect_source_candidates(video, source_path, config):
    use_fast = config.use_fast_fallback
    if not use_fast and config.long_video_seconds > 0:
        duration = probe_duration(source_path)
        if duration > config.long_video_seconds:
            LOG.info(
                "Source is %.1f min, over the %.0f min threshold. Using auto "
                "captions instead of ClipsAI and WhisperX.",
                duration / 60.0,
                config.long_video_seconds / 60.0,
            )
            use_fast = True

    if use_fast:
        selected, words = find_clips_from_captions(video, config)
        if not words and not config.use_fast_fallback:
            LOG.warning(
                "Auto captions were unusable. Falling back to ClipsAI "
                "and WhisperX."
            )
            selected, words = find_clips_with_clipsai(source_path, config)
    else:
        selected, words = find_clips_with_clipsai(source_path, config)
    return selected, words


def queue_clips_for_video(video, config, queue, queue_dir):
    source_path = download_video(video)
    selected, words = collect_source_candidates(video, source_path, config)

    if not selected:
        LOG.info(
            "No qualifying clips for %s. Marking it processed.",
            video.video_id,
        )
        return 0

    clips_dir = queue_dir / "clips"
    clips_dir.mkdir(parents=True, exist_ok=True)
    queued_at = utc_now_iso()
    staged = []

    try:
        for clip_index, candidate in enumerate(selected, start=1):
            window_words = words_in_window(words, candidate.start, candidate.end)
            rendered_path = cut_clip(
                source_path,
                video.video_id,
                clip_index,
                candidate.start,
                candidate.end,
                window_words,
                config,
            )

            hook_line = extract_hook_line(candidate.transcript)
            title = build_title(hook_line)
            hook_reason = describe_hook(candidate, hook_line)
            description = build_description(
                candidate, hook_line, video, config
            )
            clip_id = "%s_%06d" % (
                video.video_id,
                int(round(candidate.start * 100)),
            )
            dest_path = clips_dir / ("%s.mp4" % clip_id)
            shutil.move(str(rendered_path), str(dest_path))
            entry = {
                "id": clip_id,
                "file": "clips/%s.mp4" % clip_id,
                "source_video_id": video.video_id,
                "channel_id": video.channel_id or "unknown",
                "clip_index": clip_index,
                "score": round(candidate.score, 4),
                "duration_seconds": round(candidate.duration, 3),
                "start_seconds": round(candidate.start, 3),
                "end_seconds": round(candidate.end, 3),
                "title": title,
                "hook_line": hook_line,
                "hook_reason": hook_reason,
                "description": description,
                "queued_at_utc": queued_at,
            }
            staged.append((dest_path, entry))
            LOG.info(
                "Queued clip %d/%d for %s: score=%.2f duration=%.2fs title=%r why=%s",
                clip_index,
                len(selected),
                video.video_id,
                candidate.score,
                candidate.duration,
                title,
                hook_reason,
            )
    except Exception:
        for dest_path, _ in staged:
            try:
                dest_path.unlink()
            except OSError:
                pass
        raise

    staged_paths = {dest_path for dest_path, _ in staged}
    removed_paths = []
    for entry in list(queue):
        if entry.get("source_video_id") == video.video_id:
            removed_paths.append(queue_entry_path(entry, queue_dir))
            queue.remove(entry)
    queue.extend(entry for _, entry in staged)
    queue.sort(key=queue_entry_sort_key)
    save_queue(queue, queue_dir)
    for path in removed_paths:
        if path in staged_paths:
            continue
        try:
            path.unlink()
        except OSError:
            pass
    return len(staged)


def drain_upload_queue(config, queue, queue_dir):
    uploaded = 0
    if not queue:
        return 0
    queue.sort(key=queue_entry_sort_key)
    access_token = None

    while queue:
        if config.daily_upload_limit > 0:
            used = count_uploads_since(upload_window_start_utc())
            if used >= config.daily_upload_limit:
                LOG.info(
                    "Upload cap reached: %d upload(s) in the last 24h "
                    "(DAILY_UPLOAD_LIMIT=%d). %d clip(s) stay queued.",
                    used,
                    config.daily_upload_limit,
                    len(queue),
                )
                break

        entry = queue[0]
        clip_path = queue_entry_path(entry, queue_dir)
        if not clip_path.is_file() or clip_path.stat().st_size == 0:
            LOG.warning(
                "Queued clip is missing on disk: %s. Dropping it from the queue.",
                clip_path,
            )
            queue.pop(0)
            save_queue(queue, queue_dir)
            continue

        if access_token is None:
            access_token = get_access_token()

        title = str(entry.get("title") or "Watch this #shorts")
        description = str(entry.get("description") or "")
        try:
            youtube_id = upload_clip(
                access_token,
                clip_path,
                title,
                description,
                config.privacy,
            )
        except UploadLimitReached as exc:
            LOG.warning(
                "YouTube upload cap reached. %d clip(s) stay queued: %s",
                len(queue),
                exc,
            )
            break
        except Exception:
            LOG.exception(
                "Upload failed for queued clip %s. Keeping it queued for a later run.",
                entry.get("id"),
            )
            break

        short_url = (
            "https://www.youtube.com/shorts/%s" % youtube_id
            if youtube_id
            else ""
        )
        try:
            score_value = float(entry.get("score", 0.0))
        except (TypeError, ValueError):
            score_value = 0.0
        try:
            duration_value = float(entry.get("duration_seconds", 0.0))
        except (TypeError, ValueError):
            duration_value = 0.0

        row = {
            "timestamp_utc": utc_now_iso(),
            "source_video_id": str(entry.get("source_video_id", "")),
            "channel_id": str(entry.get("channel_id", "unknown")),
            "clip_index": str(entry.get("clip_index", "")),
            "clip_score": "%.4f" % score_value,
            "duration_seconds": "%.3f" % duration_value,
            "uploaded_short_url": short_url,
            "title": title,
            "hook_line": str(entry.get("hook_line", "")),
            "hook_reason": str(entry.get("hook_reason", "")),
        }
        try:
            append_upload_log(row)
        except OSError:
            LOG.exception("Uploaded clip but could not append uploads_log.csv")

        queue.pop(0)
        save_queue(queue, queue_dir)
        try:
            clip_path.unlink()
        except OSError:
            LOG.warning("Could not delete uploaded clip file %s", clip_path)

        uploaded += 1
        LOG.info(
            "Uploaded queued clip %s: %s",
            entry.get("id"),
            short_url or "(no video ID returned)",
        )
    return uploaded


def main():
    started = time.monotonic()
    try:
        config = load_config()
    except ValueError as exc:
        LOG.error("%s", exc)
        return 1

    LOG.info(
        "Starting run: duration=%.1f-%.1fs per_source=%s queue_max=%d "
        "time_budget=%.0fmin fallback=%s privacy=%s",
        config.min_dur,
        config.max_dur,
        config.max_clips_per_source or "unlimited",
        config.max_queue_clips,
        config.run_time_budget_seconds / 60.0,
        config.use_fast_fallback,
        config.privacy,
    )

    failed = False
    try:
        queue_dir = resolve_queue_dir()
        (queue_dir / "clips").mkdir(parents=True, exist_ok=True)
        queue = load_queue(queue_dir)
        LOG.info("Clip queue has %d clip(s) at %s.", len(queue), queue_dir)

        uploaded = 0
        if queue:
            try:
                uploaded += drain_upload_queue(config, queue, queue_dir)
            except Exception:
                LOG.exception("Upload phase failed. Continuing with clipping.")

        processed = load_processed()
        processed_set = set(processed)
        target_url = os.getenv("TARGET_URL", "").strip()
        sources = []

        queue_full = len(queue) >= config.max_queue_clips
        budget_spent = (
            config.run_time_budget_seconds > 0
            and time.monotonic() - started >= config.run_time_budget_seconds
        )
        if queue_full:
            LOG.info(
                "Clip queue is full (%d/%d). Skipping discovery and clipping this run.",
                len(queue),
                config.max_queue_clips,
            )
        elif budget_spent:
            LOG.info(
                "Run time budget reached. Skipping discovery and clipping this run."
            )
        elif target_url:
            LOG.info("Manual target URL: %s", target_url)
            video = resolve_target_video(target_url)
            if video.video_id in processed_set:
                LOG.info(
                    "Target video %s is already in processed.json. Nothing to clip.",
                    video.video_id,
                )
            else:
                sources = [video]
        else:
            channels = load_channels()
            if not channels:
                LOG.warning("No channels configured in channels.txt.")
            else:
                sources = discover_unseen_videos(channels, processed_set)

        clipped_sources = 0
        queued = 0
        consecutive_failures = 0
        for video in sources:
            if len(queue) >= config.max_queue_clips:
                LOG.info(
                    "Clip queue is full (%d/%d). Pausing clipping until uploads free space.",
                    len(queue),
                    config.max_queue_clips,
                )
                break
            if (
                config.run_time_budget_seconds > 0
                and time.monotonic() - started >= config.run_time_budget_seconds
            ):
                LOG.info(
                    "Run time budget reached. Pausing clipping until the next run."
                )
                break

            LOG.info("Processing source %s: %s", video.video_id, video.title)
            reset_work_dir()
            try:
                added = queue_clips_for_video(video, config, queue, queue_dir)
            except Exception:
                LOG.exception(
                    "Processing failed for %s. It was not marked as processed.",
                    video.video_id,
                )
                failed = True
                consecutive_failures += 1
                if consecutive_failures >= 3:
                    LOG.error(
                        "Stopping clipping after %d consecutive source failures.",
                        consecutive_failures,
                    )
                    break
                continue
            finally:
                cleanup_work_dir()

            consecutive_failures = 0
            processed.append(video.video_id)
            processed_set.add(video.video_id)
            save_processed(processed)
            clipped_sources += 1
            queued += added
            LOG.info(
                "Marked %s as processed after queueing %d clip(s).",
                video.video_id,
                added,
            )

        if queue:
            try:
                uploaded += drain_upload_queue(config, queue, queue_dir)
            except Exception:
                LOG.exception("Upload phase failed after clipping.")

        LOG.info(
            "Run summary: clipped %d source(s), queued %d new clip(s), "
            "uploaded %d clip(s), %d clip(s) left queued.",
            clipped_sources,
            queued,
            uploaded,
            len(queue),
        )
        if failed and clipped_sources == 0 and uploaded == 0:
            return 1
        if failed:
            LOG.warning(
                "Some source videos failed this run but other work succeeded. "
                "Failed sources stay unprocessed and will be retried."
            )
        return 0
    except Exception:
        LOG.exception("Pipeline stopped with an error.")
        return 1
    finally:
        cleanup_work_dir()


if __name__ == "__main__":
    sys.exit(main())
