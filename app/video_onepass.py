"""Opt-in editor plan: reuse fast cut, encode only when needed, optional intro."""
from __future__ import annotations

import logging
import math
import os

logger = logging.getLogger(__name__)


def _zero_stream_origin(value):
    try:
        timestamp = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(timestamp) and abs(timestamp) <= 0.001


def _positive(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number) and number > 0


def _simple_streams(info):
    return (
        info
        and _positive(info.get("duration"))
        and _positive(info.get("width"))
        and _positive(info.get("height"))
        and info.get("stream_count") == (2 if info.get("has_audio") else 1)
    )


def _aligned_audio(info):
    # Independent PTS resets in concat cannot preserve genuine A/V offsets.
    return not info.get("has_audio") or (
        _zero_stream_origin(info.get("video_start_time"))
        and _zero_stream_origin(info.get("audio_start_time"))
    )


def _needs_normalize(processor, info, profile):
    # Exactly the existing editor's passthrough policy.
    return (
        profile["downscale"]
        or info["width"] != profile["target_width"]
        or info["height"] != profile["target_height"]
        or not processor._matches_target_fps(info, profile["target_fps"])
        or info.get("sar", "1:1") != "1:1"
        or info.get("pix_fmt", "yuv420p") != "yuv420p"
    )


def _fallback(reason):
    logger.info("VIDEO_ONEPASS_FALLBACK | reason=%s | action=legacy_editor", reason)
    return None


async def try_onepass_video_intro(
    processor, *, input_path, clipped_path, output_path, source_info, profile,
    clip_window, intro_path=None, intro_duration_hint=None, stage_logger=None,
    fast_cut_state=None,
):
    """Return verified artifact metadata, or let legacy resume before publication.

    fast_cut_state is owned by the caller. A completed packet-copy attempt
    (including failure) is reused by legacy, never executed a second time.
    A direct encode uses the same legacy encoder and has a single attempt;
    the caller must stop rather than rerun it if that attempt fails.
    """
    succeeded = False
    preserve_cut = False
    direct_encode_attempted = False
    active_stages = []

    def reject_render(reason):
        if direct_encode_attempted:
            logger.warning("VIDEO_ONEPASS_FAILED | reason=%s | action=stop_direct_encode", reason)
            return None
        return _fallback(reason)

    try:
        if not _simple_streams(source_info):
            return _fallback("ambiguous_source_streams_or_duration")
        w, h, fps = (profile[k] for k in ("target_width", "target_height", "target_fps"))
        if not _positive(fps) or w <= 0 or h <= 0 or w % 2 or h % 2:
            return _fallback("invalid_output_profile")

        intro = None
        image_intro = False
        intro_duration = 0.0
        if intro_path:
            if not os.path.isfile(intro_path):
                return _fallback("intro_missing")
            image_intro = processor._is_intro_image(intro_path)
            if image_intro:
                if not _positive(intro_duration_hint):
                    return _fallback("invalid_image_intro_duration")
                intro_duration = float(intro_duration_hint)
            else:
                intro = await processor.get_video_info(intro_path, use_cache=False)
                if not _simple_streams(intro):
                    return _fallback("ambiguous_intro_streams_or_duration")
                if intro.get("rotate_filter"):
                    return _fallback("intro_rotation_not_qualified")
                if not _positive(intro.get("video_duration")):
                    return _fallback("intro_video_duration_unknown")
                intro_duration = float(intro["video_duration"])
            if not _positive(intro_duration):
                return _fallback("invalid_intro_duration")
            # Match the prepared CFR intro's frame boundary, not the input
            # container's possibly longer audio track.
            intro_frames = max(1, math.ceil(intro_duration * fps - 1e-6) if image_intro else round(intro_duration * fps))
            intro_duration = intro_frames / fps
            if intro_duration > 60:
                return _fallback("intro_duration_limit")
            if not _aligned_audio(source_info):
                return _fallback("source_av_offset")
            if source_info.get("rotate_filter"):
                return _fallback("concat_rotation_not_qualified")

        main_path = input_path
        main_info = source_info
        main_duration = float(source_info["duration"])
        requested_duration = main_duration
        seek = None
        if clip_window.should_cut:
            requested_duration = float(clip_window.duration)
            start = float(clip_window.start_time)
            # Record failure before awaiting: an ordinary exception must not
            # cause legacy to retry the same packet-copy operation.
            if fast_cut_state is not None:
                fast_cut_state["outcome"] = (False, start, 0)
            outcome = await processor.cut_video_fast(
                input_path, clipped_path, start, requested_duration,
                stage_logger=stage_logger,
            )
            if fast_cut_state is not None:
                fast_cut_state["outcome"] = outcome
                preserve_cut = bool(outcome[0])
            ok, _, actual_duration = outcome
            if ok:
                main_path = clipped_path
                main_info = await processor.get_video_info(clipped_path, use_cache=False)
                if not _simple_streams(main_info):
                    return _fallback("fast_cut_probe")
                if intro_path and not _aligned_audio(main_info):
                    return _fallback("fast_cut_av_offset")
                main_duration = float(actual_duration)
            else:
                if intro_path and source_info["has_audio"]:
                    return _fallback("accurate_audio_concat_not_qualified")
                seek = start
                main_duration = requested_duration

        if not _positive(main_duration):
            return _fallback("invalid_main_duration")
        if not intro_path and seek is None and not _needs_normalize(processor, main_info, profile):
            logger.info("VIDEO_ONEPASS_SKIP | reason=stream_copy_or_no_transform")
            return None

        def start_stage(stage, extra):
            active_stages.append(stage)
            processor._stage_started(stage_logger, stage, {"mode": "onepass", **extra})

        if clip_window.should_cut:
            start_stage("trim", {"start_time": float(clip_window.start_time), "duration": requested_duration})
        start_stage("normalize", {"target_width": w, "target_height": h, "target_fps": fps})
        expected = main_duration + intro_duration
        logger.info(
            "VIDEO_ONEPASS_START | expected_duration=%s | trimmed=%s | intro=%s | target=%sx%s@%s",
            expected, clip_window.should_cut, bool(intro_path), w, h, fps,
        )
        audio = bool(source_info["has_audio"])
        if not intro_path:
            # Already one encoder pass in legacy. Reuse its exact command and
            # audio policy, but write directly to the final artifact. Once
            # started, legacy must not retry the same expensive encoder.
            direct_encode_attempted = True
            if fast_cut_state is not None:
                fast_cut_state["direct_encode_attempted"] = True
            if seek is not None:
                ok = await processor.cut_video_accurate(
                    input_path, output_path, seek, requested_duration,
                    source_info, profile, stage_logger=stage_logger,
                )
            else:
                ok = await processor.normalize_video(
                    main_path, output_path, profile, audio, main_duration,
                    source_info.get("rotate_filter"), stage_logger=stage_logger,
                )
        else:
            start_stage("intro", {"intro_name": os.path.basename(intro_path)})
            start_stage("concat", {"with_intro": True})

            def vf(info):
                return processor._build_video_filter(
                    w, h, fps,
                    original_width=info["width"] if info else None,
                    original_height=info["height"] if info else None,
                    original_fps=None,
                    original_pix_fmt=info.get("pix_fmt") if info else None,
                )

            main_trim = f",trim=duration={main_duration:.9f}" if seek is not None else ""
            graph = (
                f"[0:v:0]setpts=PTS-STARTPTS,{vf(intro)},"
                f"trim=end_frame={intro_frames},setpts=PTS-STARTPTS[i];"
                f"[1:v:0]setpts=PTS-STARTPTS{main_trim},{vf(main_info)}[m];"
                "[i][m]concat=n=2:v=1:a=0[v]"
            )
            if audio:
                delay_ms = round(intro_duration * 1000)
                graph += (
                    ";[1:a:0]asetpts=PTS-STARTPTS,"
                    f"aresample={processor.target_sample_rate},"
                    "aformat=sample_fmts=fltp:channel_layouts=stereo,"
                    f"adelay={delay_ms}|{delay_ms}[a]"
                )
            cmd = ["ffmpeg", "-nostdin", "-xerror", "-y", "-threads", "2"]
            if image_intro:
                cmd += ["-loop", "1", "-framerate", str(fps), "-t", str(intro_duration)]
            cmd += ["-i", intro_path]
            if seek is not None:
                cmd += ["-ss", str(seek)]
            cmd += [
                "-threads", "2", "-i", main_path,
                "-filter_complex_threads", "2", "-filter_complex", graph, "-map", "[v]",
            ]
            if audio:
                cmd += ["-map", "[a]"]
            cmd += [
                *processor._cfr_output_args(fps),
                *processor._build_video_encode_args("veryfast", 26),
                "-threads:v", "2",
                *processor._build_audio_encode_args(audio, main_info),
                "-movflags", "+faststart", output_path,
            ]
            ok = await processor.run_ffmpeg_with_progress(
                cmd, "Однопроходная обработка видео",
                timeout=min(600, max(120, math.ceil(expected * 6))),
                total_duration_estimate=expected, stage_logger=stage_logger,
            )
        if not ok:
            return reject_render("render_failed")

        result = await processor.get_video_info(output_path, use_cache=False)
        if (
            not result
            or result["width"] != w or result["height"] != h
            or not processor._matches_target_fps(result, fps)
            or result.get("sar") != "1:1"
            or result.get("pix_fmt") != "yuv420p"
            or result.get("codec_name") != "h264"
            or result.get("has_audio") != audio
            or not _positive(result.get("duration"))
            or abs(float(result["duration"]) - expected) > max(0.15, 2 / fps)
        ):
            logger.warning("VIDEO_ONEPASS_VALIDATION_FAILED | expected_duration=%s", expected)
            return reject_render("output_contract")
        succeeded = True
        logger.info("VIDEO_ONEPASS_OK | duration=%s | size=%s | intro=%s", result["duration"], result["file_size"], bool(intro_path))
        return {
            "intro_info": {"duration": intro_duration} if intro_path else None,
            "main_cut_duration": requested_duration,
            "main_duration": main_duration,
        }
    except Exception:
        logger.warning(
            "VIDEO_ONEPASS_FAILED | action=%s",
            "stop_direct_encode" if direct_encode_attempted else "legacy_fallback",
            exc_info=True,
        )
        return None
    finally:
        if not succeeded:
            for stage in active_stages:
                processor._stage_failed(
                    stage_logger, stage,
                    error_text=("Однопроходная обработка не завершена" if direct_encode_attempted
                                else "Переход на резервный видеоредактор"),
                    extra={"mode": "onepass"},
                )
            paths = [output_path] if preserve_cut else [clipped_path, output_path]
            processor._remove_failed_video_artifacts(paths)
