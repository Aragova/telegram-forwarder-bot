# Video pipeline concurrency and stalled downloads

Incident 2026-11-30: a 44.3 MiB fallback transfer stopped reporting progress at 32% for over 91 minutes. One download occupied the only download slot; additional jobs were repeatedly leased.

Default limits: 2 downloads, 1 processing, 1 sending, 4 total heavy jobs. Existing explicit environment variables override defaults. After production measurement, use:

```dotenv
HEAVY_MAX_CONCURRENCY=5
HEAVY_DOWNLOAD_MAX_CONCURRENCY=3
HEAVY_PROCESS_MAX_CONCURRENCY=1
HEAVY_SEND_MAX_CONCURRENCY=1
HEAVY_VIDEO_BUFFER_LIMIT=4
```

Local Bot API remains preferred; the existing two-operation Telethon bulk lane and per-DC serialization remain intentional. A legacy video_delivery reserves one unit of all three stages. PostgreSQL excludes saturated stages before leasing. The buffer limit counts downstream pending/retry/leased/processing jobs plus reserved downloads; it is a count-based soft backpressure, not a byte quota.

Telethon ranged and native reads have 90-second idle deadlines; iterator close emits a warning after 30 seconds but remains owned and uncancelled until sender return settles. The production Telethon client protects both explicit and internal EOF iterator close (including the close invoked inside a timed read). Retry only after owned operations settle. Explicit Telegram rate limits retain their existing handling. Local Bot API getFile retains its existing 900-second request budget because it provides no incremental progress. No publication idempotency, rate-limit, or rescan safeguards are removed.

Rollout: verify effective environment, start with 2 download slots, observe mixed file sizes, two consecutive downloads plus processing and sending, disk free/cache growth, swap, CPU, throughput, retries, FloodWait and stalled-transfer warnings. Increase to 3 only if healthy. Revert to 1 download and 3 total heavy operations if needed; do not clear pending jobs or rescan as a rollout step.

Requires CI and a production-like load test before deployment. This is not a hard deadline for cancellation-resistant library or OS operations; never release a slot while its file-writing operation is still active.


### Admission fairness and stalled cleanup

The soft video buffer counts active and due downstream work, not future retry rows. Parked retry artifacts still consume disk; monitor disk usage separately. Stage-aware tenant scoring ignores jobs excluded by stage or not yet due. A runnable legacy delivery waiting five minutes can temporarily drain staged reservations, with a 60-second cooldown between priority admissions. A native iterator close failure is terminal for the affected delivery, not a reason to start another transfer.

Stage-aware fairness computes runnable counts, retry penalties and age from one eligible-job query, while keeping the existing active-work penalty. Observed GetFile/GetCdnFile FloodWait sleeps extend only the owning download's idle deadline; a genuine idle period after the wait remains bounded. A non-rate iterator cleanup failure is terminal across native and ranged transfers, with the original error retained as its cause and external cancellation preserved.

Under an active video idle deadline, a new exported MTProto sender is owned from construction through authorization and disconnected on any failed initialization before the upstream borrow lock is released. Other operations keep the upstream Telethon initialization path.
