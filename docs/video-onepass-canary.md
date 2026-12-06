# One-pass video editor canary

The existing editor remains the default. `VIDEO_ONEPASS_ENABLED=true` opts into a conservative pre-publication route for H.264, 30 fps (nominal and average), yuv420p, square pixels, no rotation, simple stream layout, verified near-zero stream start timestamps, silent video intro and optionally 48 kHz stereo source audio. Missing/nonzero stream start timestamps and audio requiring precise re-encoding after a failed fast cut use the legacy route. A one-pass render has a finite 120–600 second wall-clock timeout, scaled by expected duration. Unsupported combinations (including image intros, no intro, different FPS/rotation/audio layouts) run the original editor. The existing center window, fast packet-copy attempt, precise fallback, orientation/profile selection, silent intro, normalization, concat, thumbnail and final send contracts are preserved. Failure/validation failure removes the attempted output and falls back before any publication; cancellation propagates.

The optimized route retains veryfast/CRF 26 and AAC settings. CRF 28 is not a production default: synthetic evidence is insufficient to change quality policy.

Experiments:
- Stage 1: https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47528615346
- Stage 2: https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47529443697
- Stage 3: https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47532425238

Experimental performance does not equal production throughput. Stage 3 used synthetic short clips, two requested threads and a 4 vCPU/3800 MiB cgroup. The production integration deliberately preserves the fast-copy-first path, so benchmark speedup is not guaranteed. No C++ or PyAV dependency is introduced.

Rollout: run full CI and real editor integration tests; deploy with flag off; enable only in a controlled environment and measure VIDEO_ONEPASS_START/OK/FALLBACK and duration/audio/thumbnail correctness. Disable flag and restart via normal graceful deployment if any regression. Do not change queues, rescan or retry uncertain sends. No migration required.
