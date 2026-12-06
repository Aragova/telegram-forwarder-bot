# One-pass video editor canary

The flag `VIDEO_ONEPASS_ENABLED=true` changes the editor within the existing VideoProcessor. Disabled remains the default. Profiles, CRF 26, encoder preset, center window, final publication and thumbnail contracts remain shared.

## Execution

- Without a selected intro: use the existing cut/normalization code and the existing final acceptance checks. No alternative encoder or stricter acceptance checks. For an uncut source, read directly from the borrowed input and write to the final artifact if encoding is needed; otherwise copy once. A cut writes directly to the owned final artifact. No redundant final copy. The same normalization/accurate-cut commands run once, and their existing error handling is preserved.
- With an image or video intro: when qualified, combine normalization and concat in one encode. For a video intro, a bounded decode-only CFR frame count provides the duration estimate; container duration is not used to determine audio onset. Join video and audio in the same concat filter, supplying one video frame of silence for the intro and letting concat pad silence to the actual video boundary. Input FPS, SAR, codec, pixel format and common sample rates/channel counts are not eligibility gates. The image duration comes from the existing configuration.
- The combined route checks its own render contract before handing the result to the common final publication check. A rejected combined artifact falls back before publication. Packet-copy outcomes (including exceptions) are reused, never repeated. Cancellation propagates and temporary artifacts are cleaned.
- Remaining unqualified concat cases: ambiguous streams, nonfinite durations, invalid output profiles, source A/V timestamp offsets, rotation, accurate audio seek combined with concat. Intro decode is limited to 60 seconds of target-rate frames and 30 seconds wall time. These cases use legacy, not independently reset A/V origins.

## Time budget

Only jobs that reach the optimized combined render acquire a shared 1200-second deadline, measured from entry into that planner, including planning/fast cut. The combined FFmpeg render has its usual 120–600 second limit, clipped to remaining time. Subsequent legacy FFmpeg operations and metadata probes use the remaining budget, including concat which otherwise has only a no-progress watchdog. The deadline is invocation-local and cleared before thumbnail/publication and on every exit. The ordinary no-intro and disabled routes retain their existing timeouts. This bounds accumulated processing time for failed experimental renders; process cleanup and non-FFmpeg file operations may add time.

## Rollout

The environment flag affects **the whole worker process**, not just a chosen rule/channel. Use an isolated test worker or environment with no unrelated traffic; alternatively pause other rules and drain active jobs before enabling. Do not enable on the shared production worker just to test one channel. Compare identical inputs with the flag off/on. Monitor VIDEO_EDITOR_ROUTE, VIDEO_ONEPASS_*, VIDEO_FAST_CUT_REUSED and VIDEO_RENDER_BUDGET_EXHAUSTED; verify A/V onset and sync, duration, orientation, preview, publication, CPU/RAM, and time. Disable the flag and restart normally if any regression. No migrations, queue or transport changes.

Synthetic experiments: [Stage 1](https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47528615346), [Stage 2](https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47529443697), [Stage 3](https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47532425238). No C++ or PyAV dependency. Synthetic timings are not production throughput. The direct no-intro route removes redundant I/O, not another encode pass. Requalify production performance before rollout.
