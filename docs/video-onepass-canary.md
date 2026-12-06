# One-pass video editor canary

The flag `VIDEO_ONEPASS_ENABLED=true` opts into planning based on the existing output profile rather than requiring already-normalized inputs. Disabled remains the default. The profile, CRF 26, encoder preset, audio policy, center window and final publication/thumbnail contracts are unchanged.

- No intro: retain the legacy stream-copy/no-transform path. If normalization or accurate cutting is required, reuse the existing encoder command but write directly to the final artifact, avoiding intermediate file copies. This is already a single encoder pass in legacy, so no multi-pass speedup is promised.
- Optional image or video intro: normalize and concatenate in one FFmpeg render, with the existing orientation/profile and silent intro policy. Input FPS, SAR, codec, pixel format and common audio rates/channel counts are not eligibility gates. The output is validated.
- Packet-copy trimming: perform once; reuse its success or failure when falling back. No repeated 300-second packet-copy attempt, including exceptions. A failed direct encode stops the current attempt rather than executing the same legacy encoder again.
- Explicit fallback reasons in VIDEO_ONEPASS_FALLBACK, no-transform in VIDEO_ONEPASS_SKIP, render start/result in VIDEO_ONEPASS_START/OK, fast-cut reuse in VIDEO_FAST_CUT_REUSED.

Safety limits remain for ambiguous stream layouts, nonfinite durations, invalid output profiles, source A/V timestamp offsets in the concat route, rotation in concat, and accurate audio cuts combined with concat until their timestamp contract is qualified. Intro images use the existing configured duration; video intros require a positive video stream duration; unknown duration uses legacy to avoid audio offsets from container duration. Intro limit 60s for the optimized route. These cases continue through legacy, not through an independently reset audio clock. Combined-render errors fall back before publication; direct-encode failures stop without re-encoding, and cancellation propagates.

The optimized concat path has a 120–600 second wall-clock timeout. Legacy normalization and accurate cut use their existing deadlines. No changes to queues, transport, DB or UI.

Experiments:
- Stage 1: https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47528615346
- Stage 2: https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47529443697
- Stage 3: https://github.com/Aragova/telegram-forwarder-bot/actions/runs/47532425238

Synthetic measurements are not production throughput. Production log from 2026-12-06 showed a vertical 23fps clip with SAR 405:404 and no intro, as well as several 30fps no-intro clips. The previous narrow canary never ran on these scenarios. The new integration suite explicitly includes that 23fps/SAR profile, mixed rates/pixel formats/audio and optional intros. Real-server A/B timing is still required. Keep flag disabled until CI/reviews complete. No C++ or PyAV dependency is introduced.

Rollout: use a controlled test rule/channel, compare identical inputs, monitor VIDEO_ONEPASS_* and VIDEO_FAST_CUT_REUSED, verify A/V sync, duration, orientation, preview and publication. Disable the flag and restart normally if any regression. No migrations or queue changes.
