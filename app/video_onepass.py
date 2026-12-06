"""Conservative one-pass video+intro route, with the original editor as fallback."""
from __future__ import annotations

import logging
import math
import os

logger = logging.getLogger(__name__)


def _zero_stream_origin(value):
    """Fail closed for absent, invalid or shifted stream timestamps."""
    try:
        timestamp = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(timestamp) and abs(timestamp) <= 0.001


def _simple_cfr(info, fps):
    """Only enable for the initial, deliberately narrow compatibility envelope."""
    return (
        info
        and info.get("codec_name") == "h264"
        and info.get("pix_fmt") == "yuv420p"
        and info.get("sar") == "1:1"
        and not info.get("rotate_filter")
        and info.get("fps_rate_known") is True
        and info.get("fps") == fps
        and info.get("fps_avg") == fps
        and info.get("stream_count") == (2 if info.get("has_audio") else 1)
        and _zero_stream_origin(info.get("video_start_time"))
        and (
            not info.get("has_audio")
            or (
                _zero_stream_origin(info.get("audio_start_time"))
                and str(info.get("audio_sample_rate")) == "48000"
                and info.get("audio_channels") == 2
            )
        )
        and math.isfinite(float(info.get("duration") or 0))
        and float(info.get("duration") or 0) > 0
    )


async def try_onepass_video_intro(
    processor, *, input_path, clipped_path, output_path, source_info, profile,
    clip_window, intro_path, stage_logger=None,
):
    """Return metadata after a verified render, or None to run legacy unchanged.

    The fast-cut-first policy is preserved. If packet copy is not acceptable,
    the precise center window is used within the single encode. No publication
    or queue operations occur here; cancellation propagates to the caller.
    """
    fps = profile["target_fps"]
    if fps != 30 or not _simple_cfr(source_info, fps):
        return None
    if not intro_path or not os.path.isfile(intro_path):
        return None
    if processor._is_intro_image(intro_path):
        return None

    succeeded = False
    try:
        intro = await processor.get_video_info(intro_path, use_cache=False)
        if not _simple_cfr(intro, fps) or intro["has_audio"]:
            return None
        intro_duration = float(intro["duration"])
        if intro_duration > 60:
            return None

        main_path = input_path
        main_info = source_info
        main_duration = float(source_info["duration"])
        requested_duration = main_duration
        seek = None
        if clip_window.should_cut:
            requested_duration = float(clip_window.duration)
            start = float(clip_window.start_time)
            ok, _, actual_duration = await processor.cut_video_fast(
                input_path, clipped_path, start, requested_duration,
                stage_logger=stage_logger,
            )
            if ok:
                main_path = clipped_path
                main_info = await processor.get_video_info(clipped_path, use_cache=False)
                if not _simple_cfr(main_info, fps):
                    return None
                main_duration = float(actual_duration)
            else:
                # Seeking each decoded stream can introduce a new relative
                # offset even for an initially aligned source. Keep the legacy
                # accurate-cut path for audio until this case is qualified.
                if source_info["has_audio"]:
                    return None
                seek = start
                main_duration = requested_duration

        if main_duration <= 0 or main_duration > 600:
            return None
        w, h = profile["target_width"], profile["target_height"]
        if w <= 0 or h <= 0 or w % 2 or h % 2:
            return None
        def vf(info):
            return processor._build_video_filter(
                w, h, fps, original_width=info["width"],
                original_height=info["height"], original_fps=None,
                original_pix_fmt=info.get("pix_fmt"),
            )
        # Reset each input's timestamps, normalize and concatenate once. Audio
        # from the intro is intentionally absent, matching the old editor.
        main_trim = f"trim=duration={main_duration:.9f}," if seek is not None else ""
        graph = (
            f"[0:v:0]setpts=PTS-STARTPTS,{vf(intro)}[i];"
            f"[1:v:0]{main_trim}setpts=PTS-STARTPTS,{vf(main_info)}[m];"
            "[i][m]concat=n=2:v=1:a=0[v]"
        )
        audio = bool(source_info["has_audio"])
        if audio:
            audio_trim = f"atrim=duration={main_duration:.9f}," if seek is not None else ""
            delay_ms = round(intro_duration * 1000)
            graph += (
                f";[1:a:0]{audio_trim}asetpts=PTS-STARTPTS,"
                f"aresample={processor.target_sample_rate},"
                "aformat=sample_fmts=fltp:channel_layouts=stereo,"
                f"adelay={delay_ms}|{delay_ms}[a]"
            )
        cmd = ["ffmpeg", "-nostdin", "-xerror", "-y", "-threads", "2", "-i", intro_path]
        if seek is not None:
            cmd += ["-ss", str(seek)]
        cmd += ["-threads", "2", "-i", main_path, "-filter_complex_threads", "2",
                "-filter_complex", graph, "-map", "[v]"]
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
        logger.info("VIDEO_ONEPASS_START | expected_duration=%s | trimmed=%s", expected, clip_window.should_cut)
        # These stages share a single render, so their timing intervals
        # intentionally overlap. Emit starts before FFmpeg, not after it.
        if clip_window.should_cut:
            processor._stage_started(stage_logger, "trim", {
                "mode": "onepass", "start_time": float(clip_window.start_time),
                "duration": requested_duration,
            })
        processor._stage_started(stage_logger, "normalize", {
            "mode": "onepass", "target_width": w, "target_height": h,
            "target_fps": fps,
        })
        processor._stage_started(stage_logger, "intro", {
            "mode": "onepass", "intro_name": os.path.basename(intro_path),
        })
        processor._stage_started(stage_logger, "concat", {
            "mode": "onepass", "with_intro": True,
        })
        ok = await processor.run_ffmpeg_with_progress(
            cmd, "Однопроходная обработка видео",
            timeout=min(600, max(120, math.ceil(expected * 6))),
            total_duration_estimate=expected, stage_logger=stage_logger,
        )
        if not ok:
            return None
        result = await processor.get_video_info(output_path, use_cache=False)
        if (
            not result
            or result["width"] != w or result["height"] != h
            or not processor._matches_target_fps(result, fps)
            or result.get("sar") != "1:1"
            or result.get("pix_fmt") != "yuv420p"
            or result.get("codec_name") != "h264"
            or result.get("has_audio") != audio
            or abs(float(result["duration"]) - expected) > 0.15
        ):
            logger.warning("VIDEO_ONEPASS_VALIDATION_FAILED | expected_duration=%s", expected)
            return None
        succeeded = True
        logger.info("VIDEO_ONEPASS_OK | duration=%s | size=%s", result["duration"], result["file_size"])
        return {
            "intro_info": intro,
            "main_cut_duration": requested_duration,
            "main_duration": main_duration,
        }
    except Exception:
        logger.warning("VIDEO_ONEPASS_FAILED | action=legacy_fallback", exc_info=True)
        return None
    finally:
        if not succeeded:
            processor._remove_failed_video_artifacts([clipped_path, output_path])
