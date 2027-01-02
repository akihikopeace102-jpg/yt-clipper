# Free YouTube Clipping Pipeline

This GitHub Actions pipeline turns new long-form YouTube uploads into vertical Shorts for free. It uses zero-quota Atom RSS feeds for discovery, ClipsAI and WhisperX (or YouTube auto captions as a fast fallback), ffmpeg for 1080x1920 rendering with burned captions, and YouTube Data API v3 uploads with your own OAuth credentials.

Each run has two phases. First it uploads queued clips one by one while upload slots are free. Then it clips new source videos one by one and stores every qualifying clip in a persistent clip queue, so it keeps building backlog even when YouTube's upload limit is reached. Each source video is processed once, marked in `processed.json` only after all its selected clips are rendered and queued, and its clips are uploaded later in priority order (highest score first). The queue lives on a separate `clip-queue` branch as a single squashed commit that is force-pushed on each run, so video files never bloat the main branch history.

## Retention and reach optimizations

- Duration: candidates in the 20 to 35 second window get the strongest shape bonus. Clips over 40 seconds are penalized, and clips over 45 seconds are kept only when a sliding 6-second tension check finds continuous speech, steady word density, no long dead-air gap, and a hook, question, number, or story turn in every block. Flat long clips take a large penalty and are rejected by `MIN_CLIP_SCORE`.
- Hook-first starts: candidate starts are generated at phrase boundaries, hook trigger words (`here's where`, `turns out`, `imagine`, `what if`, `one day`, `the crazy thing`, `wait until`, `you won't believe`, `did you know`, and similar), and after greeting or setup prefixes. Leading throat-clearing (`hey guys`, `welcome back`, `today we're going to`, `before we get started`, `so`, `um`, and similar) is trimmed, and candidates that still open on setup are penalized. A hook trigger within the first few seconds is preferred as the clip start.
- Pacing and silence removal: the render builds a tightened timeline that drops hesitation fillers (`um`, `uh`, `erm`, `hmm`, and similar), trims leading and trailing dead air, and caps gaps between words at 0.2 seconds. Pauses over 0.4 seconds are counted and cut. The clip is rendered as multiple trim segments joined by ffmpeg, with captions and face tracking remapped to the new timeline. If tightening would drop a clip below `MIN_DUR`, the original timing is used instead.
- Vertical framing: output is 1080x1920. OpenCV Haar face detection samples frames through the clip, chooses the face nearest the previous speaker position, smooths the path, and emits a piecewise-linear crop expression so the active speaker stays centered. If OpenCV is unavailable or no face is found, a centered static 9:16 crop is used. Set `FACE_TRACKING=0` to force the static crop.
- Captions: high-contrast bold white text with a thick black outline and subtle shadow, split into short phrases of at most 3 words, 18 characters, or 1.6 seconds. Captions use an ASS safe-zone layout: bottom margin 540 to clear the Shorts caption and action bar, and larger right margin (230 vs 70 left) to stay clear of the right-side icon column.
- Metadata: titles are under 70 characters including ` #shorts`. The title takes the highest-scoring curiosity sentence from the clip (question, trigger, story, discovery, authority, imagination, numbers, and early position), truncates at a clause boundary, and strips dangling trailing words. Every queued clip also stores a `hook_reason` summary explaining why its hook works (for example: opens a curiosity gap; asks a direct question; fits the 20 to 35 second retention window; ends on a complete thought). The summary is written to `queue.json`, the run log, and the `hook_reason` column of `uploads_log.csv`. Existing upload logs are migrated with the new column when the first row is appended.

Clip candidates are scored on hook signals in the first 5 seconds, word density, clip shape, and an editorial signal learned from past performance. The editorial signal rewards story scenes (`someone walks up`, `one day`, `my friend`), imagination (`imagine`, `what if`), curiosity gaps (`here's where it gets`, `secret`, `turns out`, `nobody tells you`, superlatives), named subjects (`here's Lee Robinson from SpaceX`), authority (`researchers at MIT`), and discovery hooks (`scientists just discovered`, `new species`). It penalizes news intros (`welcome to`, `news recap`, `hey guys`, `in this video`), meeting jargon (`where do we stand`, `per employee`, `circle back`, `move the needle`), report stats (`the total ... is`, `median`, `a study found`), how-tos (`if you update`, `step one`, `how to`), and product promos (`waterproof`, `sneakers`, `buy now`, `sponsored by`). Clip shape adds a strong bonus for 20 to 35 second clips and for ending on a sentence boundary, penalties for ending on a dangling word, sponsor or subscribe pitches, and flat long clips. Candidates below `MIN_CLIP_SCORE` are skipped, so a source only uploads clips that clear the bar. Descriptions include the hook, optional CTA and affiliate link, source credit, and 3 hashtags. Every upload is appended to `uploads_log.csv`.

## 1. Create YouTube OAuth credentials

1. Open Google Cloud Console and create or select a project.
2. Enable **YouTube Data API v3**.
3. Configure the OAuth consent screen. Add your Google account as a test user if needed.
4. Set the consent screen publishing status to **In production**. If you leave it in Testing, Google expires refresh tokens after 7 days.
5. Create an OAuth client ID of type **Desktop app** and copy the client ID and client secret.
6. Sign in with the Google account that owns or manages the target YouTube channel.

## 2. Create a refresh token

Run the helper once on your phone or computer:

```bash
python -m pip install requests
python get_refresh_token.py
```

Open the printed URL, approve access, then paste the full redirected URL or just the `code` value. Copy the printed refresh token.

## 3. Add GitHub Secrets

In your repository, go to **Settings > Secrets and variables > Actions**.

Required repository secrets:

- `YT_CLIENT_ID`
- `YT_CLIENT_SECRET`
- `YT_REFRESH_TOKEN`

Optional values:

- `YT_COOKIES`: contents of a Netscape `cookies.txt` file, only if YouTube asks for sign-in or bot checks.
- `CTA_TEXT` and `AFFILIATE_URL`: add each as a repository Secret or Variable. They are appended to every description when present.

## 4. Choose channels

Add one channel ID per line in `channels.txt`. Channel IDs start with `UC`. Blank lines and lines starting with `#` are ignored. Discovery reads the channel's long-form `UULF` playlist feed first and falls back to the `channel_id` feed when that feed is unavailable. Shorts in the fallback feed are skipped so only long-form uploads become clipping sources.

`processed.json` and `uploads_log.csv` are committed to `main` by the workflow, and the clip queue is saved to the `clip-queue` branch. Do not edit them during a run. Only keep at most one workflow running at a time, which the workflow concurrency group already enforces.

## 5. Run and monitor from the GitHub mobile app

Open **Actions > Auto Clips > Run workflow**.

- Leave `target_url` empty to clip the newest unseen videos from `channels.txt`, one source after another, until the clip queue is full or the run time budget is reached.
- Set `target_url` to a YouTube video URL to clip only that video immediately and skip channel discovery for this run.
- Enable `fast_fallback` to skip ClipsAI and WhisperX and use YouTube auto captions instead. This is much faster.
- The schedule runs every 2 hours. Fast fallback is off for scheduled runs. Queued clips upload first whenever upload slots are free; until then, runs keep clipping and queueing more sources.

Open a run to see candidate scores, queued clip counts, and upload URLs. Review `uploads_log.csv` to compare channels, hooks, clip scores, and uploaded Shorts over time.

## Notes

- `MAX_CLIPS_PER_SOURCE` defaults to 8 and limits how many clips are extracted from one source video. Set it to `0` for no per-source cap; the queue limit and time budget still bound each run.
- `MAX_QUEUE_CLIPS` defaults to 16. Clipping pauses before starting another source once the queue has reached this count, so the queue can briefly exceed it by one source's clips. Clipping resumes as uploads free space.
- `RUN_TIME_BUDGET_MINUTES` defaults to 30. Clipping stops starting new sources after this much time so the job finishes well inside its 45 minute timeout. Set it to `0` to disable the budget.
- `MIN_CLIP_SCORE` defaults to 6.5. Candidates scoring below it are rejected, and if none pass, the source is marked processed without queueing any clips. Set it to `0` to disable the gate. Run logs show `editorial=` and `shape=` for those signals and how many candidates were rejected.
- `USE_FAST_FALLBACK=1` forces YouTube auto captions instead of ClipsAI and WhisperX. Sources longer than 45 minutes switch to auto captions automatically to fit the job timeout. Change the threshold with `LONG_VIDEO_FAST_FALLBACK_MINUTES`, or set it to `0` to always use ClipsAI and WhisperX.
- `TIGHTEN_PACING` defaults to `1`. Set it to `0` to render the original clip timing without filler removal or pause capping. Tightening only applies when the result stays at or above `MIN_DUR`; otherwise the original timing is used.
- `FACE_TRACKING` defaults to `1`. Set it to `0` to skip OpenCV face detection and always use a centered static vertical crop. Face tracking needs `opencv-python-headless`, which the workflow installs with the base dependencies.
- GitHub-hosted runners are datacenter IPs, so YouTube usually requires cookies for yt-dlp. Export `cookies.txt` from a logged-in browser session and store it as the `YT_COOKIES` secret. Without it, downloads fail with "Sign in to confirm you're not a bot".
- YouTube Data API quota uses separate daily buckets per project: `videos.insert` has a bucket of 100 calls per day at 1 quota unit each, `search.list` allows 100 calls per day, and other methods share 10,000 units per day. Daily quotas reset at midnight Pacific Time (08:00 UTC).
- `uploadLimitExceeded` (HTTP 400, "The user has exceeded the number of videos they may upload.") is not the API project quota. It is YouTube's per-channel daily upload limit, a platform restriction that covers desktop, mobile, and API uploads together. YouTube does not publish the number; it varies by country and channel history. This channel allowed 10 uploads in its latest 24-hour window. After hitting it, wait 24 hours. To raise the limit, unlock YouTube Advanced Features in YouTube Studio (Settings, Channel, Feature eligibility): verify a phone number, then build channel history or verify identity with an ID or video. Strikes lower the limit.
- `DAILY_UPLOAD_LIMIT` defaults to 10 as a local guard so the upload phase stops cleanly once `uploads_log.csv` shows 10 uploads in the last 24 hours, matching YouTube's rolling window. Clips that cannot upload stay in the queue, and the same run continues clipping new sources. If the real channel limit is lower or the guard is disabled, the pipeline still catches `uploadLimitExceeded`, leaves the remaining clips queued without failing the run, and keeps clipping. Set `DAILY_UPLOAD_LIMIT` to `0` to disable the local guard.
- The YouTube API Services compliance audit and quota extension form (https://support.google.com/youtube/contact/yt_api_form) raises the project's `videos.insert` quota beyond 100 calls per day, which is separate from the channel upload limit. It is only useful after the channel limit is high enough to need more than 100 uploads per day. There is no paid quota tier.
