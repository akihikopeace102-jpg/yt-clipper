# Free YouTube Clipping Pipeline

This GitHub Actions pipeline turns new long-form YouTube uploads into vertical Shorts for free. It uses zero-quota Atom RSS feeds for discovery, ClipsAI and WhisperX (or YouTube auto captions as a fast fallback), ffmpeg for 1080x1920 rendering with burned captions, and YouTube Data API v3 uploads with your own OAuth credentials.

Each run processes one source video and uploads at most 2 clips. Clip candidates are scored on hook signals in the first 5 seconds, word density, clip shape, and an editorial signal learned from past performance. The editorial signal rewards story scenes (`someone walks up`, `one day`, `my friend`), imagination (`imagine`, `what if`), curiosity gaps (`here's where it gets`, `secret`, `turns out`, `nobody tells you`, superlatives), named subjects (`here's Lee Robinson from SpaceX`), authority (`researchers at MIT`), and discovery hooks (`scientists just discovered`, `new species`). It penalizes news intros (`welcome to`, `news recap`, `hey guys`, `in this video`), meeting jargon (`where do we stand`, `per employee`, `circle back`, `move the needle`), report stats (`the total ... is`, `median`, `a study found`), how-tos (`if you update`, `step one`, `how to`), and product promos (`waterproof`, `sneakers`, `buy now`, `sponsored by`). Clip shape adds a bonus for 20 to 35 second clips and for ending on a sentence boundary, and penalties for ending on a dangling word and for sponsor or subscribe pitches inside the clip. Candidates below `MIN_CLIP_SCORE` are skipped, so a source only uploads clips that clear the bar. Titles come from the first sentence or hook. Descriptions include the hook, optional CTA and affiliate link, source credit, and 3 hashtags. Every upload is appended to `uploads_log.csv`.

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

`processed.json` and `uploads_log.csv` are updated and committed by the workflow. Do not edit them during a run.

## 5. Run and monitor from the GitHub mobile app

Open **Actions > Auto Clips > Run workflow**.

- Leave `target_url` empty to use the newest unseen video from `channels.txt`.
- Set `target_url` to a YouTube video URL to clip that video immediately and skip channel discovery for this run.
- Enable `fast_fallback` to skip ClipsAI and WhisperX and use YouTube auto captions instead. This is much faster.
- The schedule runs every 2 hours. Fast fallback is off for scheduled runs.

Open a run to see candidate scores and upload URLs. Review `uploads_log.csv` to compare channels, hooks, clip scores, and uploaded Shorts over time.

## Notes

- `MAX_CLIPS_PER_RUN` is hard capped at 2.
- `MIN_CLIP_SCORE` defaults to 6.5. Candidates scoring below it are rejected, and if none pass, the source is marked processed without uploading. Set it to `0` to disable the gate. Run logs show `editorial=` and `shape=` for those signals and how many candidates were rejected.
- `USE_FAST_FALLBACK=1` forces YouTube auto captions instead of ClipsAI and WhisperX. Sources longer than 45 minutes switch to auto captions automatically to fit the job timeout. Change the threshold with `LONG_VIDEO_FAST_FALLBACK_MINUTES`, or set it to `0` to always use ClipsAI and WhisperX.
- GitHub-hosted runners are datacenter IPs, so YouTube usually requires cookies for yt-dlp. Export `cookies.txt` from a logged-in browser session and store it as the `YT_COOKIES` secret. Without it, downloads fail with "Sign in to confirm you're not a bot".
- YouTube Data API quota uses separate daily buckets per project: `videos.insert` has a bucket of 100 calls per day at 1 quota unit each, `search.list` allows 100 calls per day, and other methods share 10,000 units per day. Daily quotas reset at midnight Pacific Time (08:00 UTC).
- `uploadLimitExceeded` (HTTP 400, "The user has exceeded the number of videos they may upload.") is not the API project quota. It is YouTube's per-channel daily upload limit, a platform restriction that covers desktop, mobile, and API uploads together. YouTube does not publish the number; it varies by country and channel history. This channel allowed 10 uploads in its latest 24-hour window. After hitting it, wait 24 hours. To raise the limit, unlock YouTube Advanced Features in YouTube Studio (Settings, Channel, Feature eligibility): verify a phone number, then build channel history or verify identity with an ID or video. Strikes lower the limit.
- `DAILY_UPLOAD_LIMIT` defaults to 10 as a local guard so runs stop cleanly once `uploads_log.csv` shows 10 uploads since midnight Pacific. YouTube's channel limit is a rolling 24-hour window, not a midnight reset, so a run after the local reset may still get `uploadLimitExceeded`. The pipeline catches that error, exits without failing the run, and leaves the source unprocessed until a later run succeeds. Set `DAILY_UPLOAD_LIMIT` to `0` to disable the local guard.
- The YouTube API Services compliance audit and quota extension form (https://support.google.com/youtube/contact/yt_api_form) raises the project's `videos.insert` quota beyond 100 calls per day, which is separate from the channel upload limit. It is only useful after the channel limit is high enough to need more than 100 uploads per day. There is no paid quota tier.
