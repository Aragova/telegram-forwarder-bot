"""Optimized concat only; ordinary encoding remains owned by VideoProcessor."""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
import logging
import math
import os
import time

from .subprocess_safety import communicate_safely

logger = logging.getLogger(__name__)

# Scope is set/reset by the invocation, never shared across concurrent jobs.
render_deadline = ContextVar("video_render_deadline", default=None)
RENDER_BUDGET_SECONDS = 1200


def remaining_render_seconds(timeout):
    deadline = render_deadline.get()
    if deadline is None:
        return timeout
    remaining = max(0.0, deadline - time.monotonic())
    return remaining if timeout is None else min(remaining, timeout)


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
    # Until shifted main segments are qualified, keep their original editor.
    return not info.get("has_audio") or (
        _zero_stream_origin(info.get("video_start_time"))
        and _zero_stream_origin(info.get("audio_start_time"))
    )


def _fallback(reason):
    logger.info("VIDEO_ONEPASS_FALLBACK | reason=%s | action=legacy_editor", reason)
    return None


async def _count_intro_frames(path, fps):
    """Count actual CFR frames without encoding or storing a second video.

    Bound both decoded frame count and elapsed time. The count is for
    diagnostics/validation; concat itself determines the A/V boundary.
    """
    limit = math.floor(60 * fps) + 1
    timeout = remaining_render_seconds(30)
    if timeout <= 0:
        return None
    cmd = [
        "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-threads", "2",
        "-i", path, "-map", "0:v:0", "-an", "-sn", "-dn",
        "-filter_threads", "1", "-vf", f"setpts=PTS-STARTPTS,fps={fps}",
        "-frames:v", str(limit), "-fps_mode", "passthrough",
        "-progress", "pipe:1", "-nostats", "-f", "null", "-",
    ]
    process = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, _ = await communicate_safely(process, timeout_seconds=timeout)
    if process.returncode:
        return None
    return _parse_intro_frame_count(stdout, limit)


def _parse_intro_frame_count(stdout, limit):
    # Only the final count is authoritative; never reuse an earlier
    # intermediate frame count after a malformed final progress record.
    frames = None
    for line in stdout.decode(errors="replace").splitlines():
        if line.startswith("frame="):
            try:
                frames = int(line.split("=", 1)[1].strip())
            except ValueError:
                frames = None
    return frames if frames is not None and 0 < frames < limit else None


async def try_onepass_video_intro(
    processor, *, input_path, clipped_path, output_path, source_info, profile,
    clip_window, intro_path=None, intro_duration_hint=None, stage_logger=None,
    fast_cut_state=None,
):
    """Optimize only a real concat operation, with a single fast-cut attempt."""
    succeeded = False
    preserve_cut = False
    active_stages = []
    started = time.monotonic()
    try:
        if not intro_path or not os.path.isfile(intro_path):
            return _fallback("intro_missing")
        if not _simple_streams(source_info):
            return _fallback("ambiguous_source_streams_or_duration")
        w, h, fps = (profile[k] for k in ("target_width", "target_height", "target_fps"))
        if not _positive(fps) or w <= 0 or h <= 0 or w % 2 or h % 2:
            return _fallback("invalid_output_profile")
        if not _aligned_audio(source_info):
            return _fallback("source_av_offset")
        if source_info.get("rotate_filter"):
            return _fallback("concat_rotation_not_qualified")

        image_intro = processor._is_intro_image(intro_path)
        intro = None
        if image_intro:
            if not _positive(intro_duration_hint) or float(intro_duration_hint) > 60:
                return _fallback("invalid_image_intro_duration")
            intro_frames = max(1, math.ceil(float(intro_duration_hint) * fps - 1e-6))
        else:
            intro = await processor.get_video_info(intro_path, use_cache=False)
            if not _simple_streams(intro):
                return _fallback("ambiguous_intro_streams_or_duration")
            if intro.get("rotate_filter"):
                return _fallback("intro_rotation_not_qualified")
            # Container/stream duration is not evidence of decoded frame count.
            intro_frames = await _count_intro_frames(intro_path, fps)
            if intro_frames is None:
                return _fallback("intro_frame_count_unavailable")
        intro_duration = intro_frames / fps

        main_path = input_path
        main_info = source_info
        main_duration = float(source_info["duration"])
        requested_duration = main_duration
        seek = None
        if clip_window.should_cut:
            requested_duration = float(clip_window.duration)
            start = float(clip_window.start_time)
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
                if not _aligned_audio(main_info):
                    return _fallback("fast_cut_av_offset")
                main_duration = float(actual_duration)
            else:
                if source_info["has_audio"]:
                    return _fallback("accurate_audio_concat_not_qualified")
                seek = start
                main_duration = requested_duration

        if not _positive(main_duration):
            return _fallback("invalid_main_duration")
        if bool(main_info["has_audio"]) != bool(source_info["has_audio"]):
            return _fallback("fast_cut_audio_changed")
        audio = bool(main_info["has_audio"])
        # Preserve configured output channel counts. The optimized concat
        # graph is qualified for mono/stereo; the ordinary editor owns other
        # output layouts. Multichannel sources downmixed to <=2 remain eligible.
        channels = processor._validate_channels(main_info.get("audio_channels")) if audio else None
        if audio and channels not in (1, 2):
            return _fallback("multichannel_output_layout")

        def start_stage(stage, extra):
            active_stages.append(stage)
            processor._stage_started(stage_logger, stage, {"mode": "onepass", **extra})

        if clip_window.should_cut:
            start_stage("trim", {"start_time": float(clip_window.start_time), "duration": requested_duration})
        start_stage("normalize", {"target_width": w, "target_height": h, "target_fps": fps})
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
        intro_trim = f",trim=end_frame={intro_frames}" if image_intro else ""
        graph = (
            f"[0:v:0]setpts=PTS-STARTPTS,{vf(intro)}{intro_trim},setpts=PTS-STARTPTS[i];"
            f"[1:v:0]setpts=PTS-STARTPTS{main_trim},{vf(main_info)}[m]"
        )
        if audio:
            # One-frame silence is automatically padded to the actual video
            # segment by concat. Never delay audio by guessed metadata.
            # At least one video frame also covers single-frame intros.
            rate = processor._validate_sample_rate(main_info.get("audio_sample_rate"))
            layout = "mono" if channels == 1 else "stereo"
            silence_samples = max(1, math.ceil(rate / fps))
            graph += (
                f";anullsrc=r={rate}:cl={layout},atrim=end_sample={silence_samples},"
                "asetpts=PTS-STARTPTS[s];"
                f"[1:a:0]asetpts=PTS-STARTPTS,aresample={rate},"
                f"aformat=sample_fmts=fltp:channel_layouts={layout}[ma];"
                "[i][s][m][ma]concat=n=2:v=1:a=1[v][a]"
            )
        else:
            graph += ";[i][m]concat=n=2:v=1:a=0[v]"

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
        expected = main_duration + intro_duration
        # A failed combined render and subsequent legacy recovery share one
        # deadline, including time already spent on planning and fast cut.
        # The outer processor owns the ContextVar scope/reset.
        if fast_cut_state is not None:
            render_deadline.set(started + RENDER_BUDGET_SECONDS)
        timeout = remaining_render_seconds(min(600, max(120, math.ceil(expected * 6))))
        if timeout <= 0:
            return _fallback("render_budget_exhausted")
        logger.info("VIDEO_ONEPASS_START | expected_duration=%s | intro_frames=%s | target=%sx%s@%s", expected, intro_frames, w, h, fps)
        ok = await processor.run_ffmpeg_with_progress(
            cmd, "Однопроходная обработка видео", timeout=timeout,
            total_duration_estimate=expected, stage_logger=stage_logger,
        )
        if not ok:
            return _fallback("render_failed")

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
            return _fallback("output_contract")
        succeeded = True
        logger.info("VIDEO_ONEPASS_OK | duration=%s | size=%s | intro_frames=%s", result["duration"], result["file_size"], intro_frames)
        return {
            "intro_info": {"duration": intro_duration},
            "main_cut_duration": requested_duration,
            "main_duration": main_duration,
        }
    except Exception:
        logger.warning("VIDEO_ONEPASS_FAILED | action=legacy_fallback", exc_info=True)
        return None
    finally:
        if not succeeded:
            for stage in active_stages:
                processor._stage_failed(
                    stage_logger, stage, error_text="Переход на резервный видеоредактор",
                    extra={"mode": "onepass"},
                )
            paths = [output_path] if preserve_cut else [clipped_path, output_path]
            processor._remove_failed_video_artifacts(paths)
