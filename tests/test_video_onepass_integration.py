"""Integration coverage for the opt-in route, including the untouched legacy fallback."""
import asyncio
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from app.video_clip_duration import calculate_center_clip_window
from app.video_onepass import (
    _aligned_audio, _parse_intro_frame_count, remaining_render_seconds,
    render_deadline, try_onepass_video_intro,
)
from app.video_processor import VideoProcessor, config

pytestmark = pytest.mark.skipif(
    not shutil.which("ffmpeg") or not shutil.which("ffprobe"),
    reason="FFmpeg and FFprobe required",
)


def fixture_video(path, *, size="320x180", duration=3, audio=False, rate=30, audio_offset=0, sample_rate=48000, channels=2, sar="1/1", codec="libx264", pix_fmt="yuv420p"):
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
           "-f", "lavfi", "-i", f"testsrc2=size={size}:rate={rate}:duration={duration}"]
    if audio:
        if audio_offset:
            cmd += ["-itsoffset", str(audio_offset)]
        cmd += ["-f", "lavfi", "-i", f"sine=frequency=997:sample_rate={sample_rate}:duration={duration-audio_offset}",
                "-c:a", "aac", "-ac", str(channels)]
    else:
        cmd += ["-an"]
    cmd += ["-vf", f"setsar={sar}:max=10000", "-c:v", codec, "-threads", "1", "-g", "30",
            "-pix_fmt", pix_fmt, str(path)]
    subprocess.run(cmd, check=True, timeout=60, capture_output=True)


@pytest.fixture
def processor(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "video_onepass_enabled", True)
    p = VideoProcessor(bot=object())
    p.temp_dir = str(tmp_path)
    p.intros_dir = str(tmp_path)
    p.min_free_space_gb = 0
    p.target_fps = 30
    return p


@pytest.mark.parametrize("cut,audio", [(False, False), (False, True), (True, False)])
def test_onepass_preserves_editor_contract(tmp_path, processor, monkeypatch, cut, audio):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source, duration=12 if cut else 3, audio=audio)
    fixture_video(intro, size="160x90", duration=2)
    if cut:
        async def force_precise(*args, **kwargs):
            return False, 0, 0
        monkeypatch.setattr(processor, "cut_video_fast", force_precise)

    async def unexpected_legacy(*args, **kwargs):
        pytest.fail("supported fixture unexpectedly entered legacy encoder")
    monkeypatch.setattr(processor, "normalize_video", unexpected_legacy)
    monkeypatch.setattr(processor, "cut_video_accurate", unexpected_legacy)
    monkeypatch.setattr(processor, "create_intro_matching_video", unexpected_legacy)
    monkeypatch.setattr(processor, "concat_videos_safe", unexpected_legacy)
    events = []
    real_render = processor.run_ffmpeg_with_progress
    expected_stages = (["trim"] if cut else []) + ["normalize", "intro", "concat"]

    async def track_render(cmd, operation, *args, **kwargs):
        if operation == "Однопроходная обработка видео":
            starts = [
                e["extra"]["stage"] for e in events
                if e["event_type"] == "video_stage_started"
                and e["extra"].get("mode") == "onepass"
            ]
            assert starts == expected_stages
            assert not any(
                e["event_type"] == "video_stage_completed"
                and e["extra"].get("mode") == "onepass" for e in events
            )
        return await real_render(cmd, operation, *args, **kwargs)

    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track_render)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
            stage_logger=lambda **event: events.append(event),
        )
        assert artifact
        onepass_events = [e for e in events if e["extra"].get("mode") == "onepass"]
        for stage in expected_stages:
            assert [e["event_type"] for e in onepass_events if e["extra"]["stage"] == stage] == [
                "video_stage_started", "video_stage_completed",
            ]
        assert artifact["has_intro"] is True
        assert artifact["trim_applied"] is cut
        assert artifact["processing_diagnostics"]["intro_duration_seconds"] == pytest.approx(2, abs=0.1)
        assert artifact["duration"] == pytest.approx(12 if cut else 5, abs=0.15)
        assert (artifact["width"], artifact["height"]) == (320, 180)
        assert artifact["thumbnail_path"]
        out = artifact["processed_video_path"]
        info = await processor.get_video_info(out, use_cache=False)
        assert info["has_audio"] is audio and info["fps_avg"] == 30
        assert info["sar"] == "1:1"
        assert source.is_file() and intro.is_file()
        subprocess.run(["ffmpeg", "-v", "error", "-xerror", "-i", out, "-f", "null", "-"],
                       check=True, timeout=60, capture_output=True)
        if audio:
            # 2-second silent intro, then the source tone.
            import array
            pcm = subprocess.check_output(
                ["ffmpeg", "-v", "error", "-i", out, "-vn", "-ac", "1",
                 "-ar", "48000", "-f", "s16le", "-"], timeout=60,
            )
            samples = array.array("h")
            samples.frombytes(pcm)
            assert max(abs(x) for x in samples[:int(1.9 * 48000)]) < 200
            assert max(abs(x) for x in samples[int(2.1 * 48000):int(2.3 * 48000)]) > 1000

    asyncio.run(run())


@pytest.mark.parametrize("reason", ["disabled", "different_intro_fps", "render_failed", "no_intro"])
def test_onepass_legacy_fallback(tmp_path, processor, monkeypatch, reason):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source)
    fixture_video(intro, size="160x90", duration=2, rate=15 if reason == "different_intro_fps" else 30)
    calls = []
    real = processor.run_ffmpeg_with_progress

    async def track(cmd, operation, *args, **kwargs):
        if operation == "Однопроходная обработка видео":
            calls.append(operation)
            assert 120 <= kwargs["timeout"] <= 600
            if reason == "render_failed":
                Path(cmd[-1]).write_bytes(b"partial")
                return False
        return await real(cmd, operation, *args, **kwargs)

    legacy_calls = []
    real_concat = processor.concat_videos_safe

    async def track_concat(*args, **kwargs):
        legacy_calls.append(True)
        return await real_concat(*args, **kwargs)

    monkeypatch.setattr(processor, "concat_videos_safe", track_concat)
    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track)
    if reason == "disabled":
        monkeypatch.setattr(config, "video_onepass_enabled", False)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=reason != "no_intro",
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact
        assert artifact["has_intro"] is (reason != "no_intro")
        assert artifact["duration"] == pytest.approx(3 if reason == "no_intro" else 5, abs=0.2)
        assert len(calls) == (1 if reason in {"render_failed", "different_intro_fps"} else 0)
        assert legacy_calls == ([True] if reason in {"render_failed", "disabled"} else [])
        assert source.is_file() and intro.is_file()
        assert Path(artifact["processed_video_path"]).stat().st_size > 7

    asyncio.run(run())


def test_onepass_cancel_does_not_fallback_or_delete_source(tmp_path, processor, monkeypatch):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source)
    fixture_video(intro, duration=2)

    async def cancelled(cmd, operation, *args, **kwargs):
        assert operation == "Однопроходная обработка видео"
        Path(cmd[-1]).write_bytes(b"partial")
        raise asyncio.CancelledError

    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", cancelled)

    async def run():
        with pytest.raises(asyncio.CancelledError):
            await processor.build_processed_video(
                input_file_path=str(source), add_intro=True,
                intro_name_horizontal=intro.name,
            )
        assert set(tmp_path.iterdir()) == {source, intro}
    asyncio.run(run())


@pytest.mark.parametrize("video_start,audio_start", [
    ("0.000000", "1.000000"),
    ("0.000000", None),
    ("N/A", "0.000000"),
    ("nan", "0.000000"),
    ("0.000000", "-0.021333"),
    ("1.000000", "1.000000"),
])
def test_onepass_rejects_unqualified_stream_origins(video_start, audio_start):
    info = {
        "codec_name": "h264", "pix_fmt": "yuv420p", "sar": "1:1",
        "fps_rate_known": True, "fps": 30, "fps_avg": 30,
        "stream_count": 2, "has_audio": True, "audio_sample_rate": "48000",
        "audio_channels": 2, "duration": 3,
        "video_start_time": video_start, "audio_start_time": audio_start,
    }
    assert not _aligned_audio(info)
    assert _aligned_audio(dict(info, video_start_time="0", audio_start_time="0"))


def test_shifted_audio_uses_legacy_route(tmp_path, processor, monkeypatch):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source, audio=True, audio_offset=1)
    fixture_video(intro, duration=2)
    legacy_calls = []
    real_concat = processor.concat_videos_safe
    real_run = processor.run_ffmpeg_with_progress

    async def track_concat(*args, **kwargs):
        legacy_calls.append(True)
        return await real_concat(*args, **kwargs)

    async def track_run(cmd, operation, *args, **kwargs):
        assert operation != "Однопроходная обработка видео"
        return await real_run(cmd, operation, *args, **kwargs)

    monkeypatch.setattr(processor, "concat_videos_safe", track_concat)
    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track_run)

    async def run():
        info = await processor.get_video_info(str(source), use_cache=False)
        assert float(info["audio_start_time"]) > 0.9
        assert not _aligned_audio(info)
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact and artifact["has_intro"]
        assert legacy_calls == [True]
        assert source.is_file() and intro.is_file()

    asyncio.run(run())


@pytest.mark.parametrize("fast_succeeds", [False, True])
def test_audio_cut_rejects_unqualified_timestamps(tmp_path, processor, monkeypatch, fast_succeeds):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    shifted = tmp_path / "shifted.mp4"
    cut, output = tmp_path / "cut.mp4", tmp_path / "out.mp4"
    fixture_video(source, duration=12, audio=True)
    fixture_video(intro, duration=2)
    fixture_video(shifted, duration=10, audio=True, audio_offset=1)

    async def fake_fast(_src, dest, *_args, **_kwargs):
        if fast_succeeds:
            shutil.copyfile(shifted, dest)
        return fast_succeeds, 1, 10 if fast_succeeds else 0

    async def unexpected_render(*args, **kwargs):
        pytest.fail("unqualified audio cut entered one-pass renderer")

    monkeypatch.setattr(processor, "cut_video_fast", fake_fast)
    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", unexpected_render)

    async def run():
        info = await processor.get_video_info(str(source), use_cache=False)
        assert _aligned_audio(info)
        result = await try_onepass_video_intro(
            processor, input_path=str(source), clipped_path=str(cut),
            output_path=str(output), source_info=info,
            profile=processor._get_processing_profile(info),
            clip_window=calculate_center_clip_window(info["duration"], 10),
            intro_path=str(intro),
        )
        assert result is None
        assert not cut.exists() and not output.exists()
        assert source.is_file() and intro.is_file() and shifted.is_file()

    asyncio.run(run())


@pytest.mark.parametrize("with_intro", [False, True])
@pytest.mark.parametrize("rate,sar,sample_rate,channels,codec,pix_fmt", [
    (23, "405/404", 44100, 1, "libx264", "yuv420p"),
    (25, "4/3", 48000, 2, "libx264", "yuv444p"),
    (60, "1/1", 44100, 2, "libx264", "yuv420p"),
    ("30000/1001", "4/3", 44100, 2, "mpeg4", "yuv420p"),
])
def test_heterogeneous_inputs(tmp_path, processor, monkeypatch, with_intro, rate, sar, sample_rate, channels, codec, pix_fmt):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source, rate=rate, sar=sar, audio=True, sample_rate=sample_rate,
                  channels=channels, codec=codec, pix_fmt=pix_fmt)
    fixture_video(intro, size="160x90", duration=2, rate=15, audio=True)
    renders = []
    real_run = processor.run_ffmpeg_with_progress

    async def track(cmd, operation, *args, **kwargs):
        renders.append(operation)
        return await real_run(cmd, operation, *args, **kwargs)

    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track)

    async def run():
        info = await processor.get_video_info(str(source), use_cache=False)
        profile = processor._get_processing_profile(info)
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=with_intro,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact and artifact["has_intro"] is with_intro
        assert artifact["duration"] == pytest.approx(5 if with_intro else 3, abs=0.15)
        assert renders == ["Однопроходная обработка видео" if with_intro else "Нормализация"]
        final = await processor.get_video_info(artifact["processed_video_path"], use_cache=False)
        assert final["sar"] == "1:1" and final["pix_fmt"] == "yuv420p"
        assert processor._matches_target_fps(final, profile["target_fps"])
        assert int(final["audio_sample_rate"]) == sample_rate
        assert final["audio_channels"] == channels
        assert final["has_audio"]
        assert source.is_file() and intro.is_file()

    asyncio.run(run())


def test_image_intro_in_one_pass(tmp_path, processor, monkeypatch):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.png"
    fixture_video(source, rate=25, audio=True, sample_rate=44100)
    subprocess.run(
        ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=red:s=160x90",
         "-frames:v", "1", "-threads", "1", str(intro)],
        check=True, timeout=30, capture_output=True,
    )
    monkeypatch.setattr(config, "intro_duration", 2)
    async def forbidden(*args, **kwargs):
        pytest.fail("image intro unexpectedly entered legacy encoder")
    monkeypatch.setattr(processor, "create_intro_matching_video", forbidden)
    monkeypatch.setattr(processor, "concat_videos_safe", forbidden)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact and artifact["has_intro"]
        assert artifact["duration"] == pytest.approx(5, abs=0.15)
        assert source.is_file() and intro.is_file()

    asyncio.run(run())


@pytest.mark.parametrize("fast_succeeds", [True, False])
def test_fast_cut_is_not_repeated_on_fallback(tmp_path, processor, monkeypatch, fast_succeeds):
    source, intro, shifted = tmp_path / "source.mp4", tmp_path / "intro.mp4", tmp_path / "shifted.mp4"
    fixture_video(source, duration=12, audio=True)
    fixture_video(intro, duration=2)
    fixture_video(shifted, duration=10, audio=True, audio_offset=1)
    calls = []

    async def fake_fast(_src, dest, *_args, **_kwargs):
        calls.append(True)
        if fast_succeeds:
            shutil.copyfile(shifted, dest)
        return fast_succeeds, 1, 10 if fast_succeeds else 0

    monkeypatch.setattr(processor, "cut_video_fast", fake_fast)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact and artifact["has_intro"] and artifact["trim_applied"]
        assert calls == [True]
        assert source.is_file() and intro.is_file() and shifted.is_file()

    asyncio.run(run())


def test_no_intro_accurate_audio_cut_writes_final_directly(tmp_path, processor, monkeypatch):
    source = tmp_path / "source.mp4"
    fixture_video(source, duration=12, audio=True, rate=25, sar="4/3", sample_rate=44100)
    calls = []

    async def failed_fast(*args, **kwargs):
        calls.append("fast")
        return False, 0, 0

    real_accurate = processor.cut_video_accurate

    async def track_accurate(*args, **kwargs):
        calls.append("accurate")
        return await real_accurate(*args, **kwargs)

    monkeypatch.setattr(processor, "cut_video_fast", failed_fast)
    monkeypatch.setattr(processor, "cut_video_accurate", track_accurate)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=False, clip_duration_seconds=10,
        )
        assert artifact and artifact["trim_applied"] and not artifact["has_intro"]
        assert artifact["duration"] == pytest.approx(10, abs=0.15)
        assert calls == ["fast", "accurate"]
        assert not list(tmp_path.glob("clipped_video_*"))
        assert source.is_file()

    asyncio.run(run())


def test_vertical_23fps_non_square_sar_no_intro(tmp_path, processor, monkeypatch):
    source = tmp_path / "source.mp4"
    fixture_video(source, size="180x320", rate=23, sar="405/404",
                  audio=True, sample_rate=44100, duration=2)
    real_run = processor.run_ffmpeg_with_progress
    renders = []

    async def track(cmd, operation, *args, **kwargs):
        renders.append((operation, cmd[-1]))
        return await real_run(cmd, operation, *args, **kwargs)

    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track)

    async def run():
        before = await processor.get_video_info(str(source), use_cache=False)
        assert before["sar"] == "405:404"
        artifact = await processor.build_processed_video(
            input_file_path=str(source), clip_duration_seconds=120,
        )
        assert artifact and not artifact["has_intro"]
        assert renders == [("Нормализация", artifact["processed_video_path"])]
        final = await processor.get_video_info(artifact["processed_video_path"], use_cache=False)
        assert (final["width"], final["height"], final["fps"], final["sar"]) == (720, 1280, 23, "1:1")
        assert int(final["audio_sample_rate"]) == 44100
        assert source.is_file()

    asyncio.run(run())


@pytest.mark.parametrize("invalid_duration", [None, "N/A", "0", "nan", "5"])
def test_intro_boundary_uses_decoded_frames_not_metadata(
    tmp_path, processor, monkeypatch, invalid_duration
):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source, audio=True)
    fixture_video(intro, duration=2, audio=True)
    real_probe = processor.get_video_info

    async def probe(path, *args, **kwargs):
        info = await real_probe(path, *args, **kwargs)
        if str(path) == str(intro) and info:
            return dict(info, video_duration=invalid_duration, duration=5.0)
        return info

    async def forbidden(*args, **kwargs):
        pytest.fail("valid decoded intro unexpectedly entered legacy encoder")

    monkeypatch.setattr(processor, "get_video_info", probe)
    monkeypatch.setattr(processor, "concat_videos_safe", forbidden)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact and artifact["has_intro"]
        assert artifact["duration"] == pytest.approx(5, abs=0.15)
        assert artifact["processing_diagnostics"]["intro_duration_seconds"] == pytest.approx(2, abs=0.04)
        import array
        pcm = subprocess.check_output(
            ["ffmpeg", "-v", "error", "-i", artifact["processed_video_path"],
             "-vn", "-ac", "1", "-ar", "48000", "-f", "s16le", "-"], timeout=60,
        )
        samples = array.array("h")
        samples.frombytes(pcm)
        assert max(abs(x) for x in samples[:int(1.9 * 48000)]) < 200
        assert max(abs(x) for x in samples[int(2.1 * 48000):int(2.3 * 48000)]) > 1000
        assert source.is_file() and intro.is_file()

    asyncio.run(run())


def test_fast_cut_exception_is_not_retried(tmp_path, processor, monkeypatch):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source, duration=12, audio=True)
    fixture_video(intro, duration=2)
    calls = []

    async def broken_fast(_src, dest, *_args, **_kwargs):
        calls.append("fast")
        Path(dest).write_bytes(b"partial")
        raise OSError("probe failed after packet copy")

    real_accurate = processor.cut_video_accurate

    async def track_accurate(*args, **kwargs):
        calls.append("accurate")
        return await real_accurate(*args, **kwargs)

    monkeypatch.setattr(processor, "cut_video_fast", broken_fast)
    monkeypatch.setattr(processor, "cut_video_accurate", track_accurate)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact and artifact["trim_applied"] and artifact["has_intro"]
        assert calls == ["fast", "accurate"]
        assert source.is_file() and intro.is_file()

    asyncio.run(run())


@pytest.mark.parametrize("cut", [False, True])
@pytest.mark.parametrize("failure", ["false", "exception", "invalid_output"])
def test_direct_encode_failure_does_not_repeat(tmp_path, processor, monkeypatch, cut, failure):
    source = tmp_path / "source.mp4"
    fixture_video(source, duration=12 if cut else 3, sar="4/3", audio=True)
    calls = []

    async def fast(*args, **kwargs):
        calls.append("fast")
        return False, 0, 0

    async def encode(_src, dest, *_args, **_kwargs):
        calls.append("encode")
        Path(dest).write_bytes(b"partial")
        if failure == "exception":
            raise OSError("encoder launch failed")
        return failure == "invalid_output"

    monkeypatch.setattr(processor, "cut_video_fast", fast)
    monkeypatch.setattr(processor, "normalize_video", encode)
    monkeypatch.setattr(processor, "cut_video_accurate", encode)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=False, clip_duration_seconds=10,
        )
        assert artifact is False
        assert calls == (["fast", "encode"] if cut else ["encode"])
        assert set(tmp_path.iterdir()) == {source}

    asyncio.run(run())


def test_fast_cut_cancellation_does_not_fallback(tmp_path, processor, monkeypatch):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source, duration=12)
    fixture_video(intro, duration=2)
    calls = []

    async def cancelled(_src, dest, *_args, **_kwargs):
        calls.append("fast")
        Path(dest).write_bytes(b"partial")
        raise asyncio.CancelledError

    async def forbidden(*args, **kwargs):
        pytest.fail("cancellation entered legacy encoder")

    monkeypatch.setattr(processor, "cut_video_fast", cancelled)
    monkeypatch.setattr(processor, "cut_video_accurate", forbidden)

    async def run():
        with pytest.raises(asyncio.CancelledError):
            await processor.build_processed_video(
                input_file_path=str(source), add_intro=True,
                intro_name_horizontal=intro.name, clip_duration_seconds=10,
            )
        assert calls == ["fast"]
        assert set(tmp_path.iterdir()) == {source, intro}

    asyncio.run(run())


@pytest.mark.parametrize("fast_cut", [False, True])
def test_no_intro_short_audio_matches_legacy(tmp_path, processor, monkeypatch, fast_cut):
    """The center clip can legitimately contain no audio, even with an audio stream in the source."""
    source = tmp_path / "source.mp4"
    subprocess.run(
        ["ffmpeg", "-v", "error", "-y",
         "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25:duration=14",
         "-f", "lavfi", "-i", "sine=frequency=997:sample_rate=44100:duration=0.5",
         "-vf", "setsar=4/3", "-c:v", "libx264", "-threads", "1",
         "-g", "25", "-c:a", "aac", str(source)],
        check=True, timeout=60, capture_output=True,
    )
    calls = []

    async def cut(_src, dest, start, duration, **kwargs):
        calls.append("fast")
        if not fast_cut:
            return False, start, 0
        # The clipped artifact contains only video, as can happen when
        # the source audio ends before the selected keyframe window.
        subprocess.run(
            ["ffmpeg", "-v", "error", "-y", "-ss", str(start), "-i", _src,
             "-t", str(duration), "-an", "-c:v", "copy", dest],
            check=True, timeout=60, capture_output=True,
        )
        info = await processor.get_video_info(dest, use_cache=False)
        return True, start, info["duration"]

    monkeypatch.setattr(processor, "cut_video_fast", cut)
    real_run = processor.run_ffmpeg_with_progress

    async def track(cmd, operation, *args, **kwargs):
        calls.append(operation)
        return await real_run(cmd, operation, *args, **kwargs)

    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track)

    async def run():
        results = []
        for enabled in (False, True):
            monkeypatch.setattr(config, "video_onepass_enabled", enabled)
            calls.clear()
            artifact = await processor.build_processed_video(
                input_file_path=str(source), add_intro=False, clip_duration_seconds=10,
            )
            assert artifact and artifact["trim_applied"] and not artifact["has_intro"]
            info = await processor.get_video_info(artifact["processed_video_path"], use_cache=False)
            assert not info["has_audio"]
            assert calls == ["fast", "Нормализация" if fast_cut else "Точная обрезка"]
            results.append((info["duration"], info["width"], info["height"], info["fps"], info["has_audio"]))
        assert results[0] == results[1]
        assert source.is_file()

    asyncio.run(run())


def test_no_intro_no_transform_copies_once(tmp_path, processor, monkeypatch):
    source = tmp_path / "source.mp4"
    fixture_video(source)
    copied = []
    real_copy = shutil.copy2

    def track(src, dest, *args, **kwargs):
        copied.append((str(src), str(dest)))
        return real_copy(src, dest, *args, **kwargs)

    monkeypatch.setattr(shutil, "copy2", track)

    async def run():
        artifact = await processor.build_processed_video(input_file_path=str(source))
        assert artifact
        assert copied == [(str(source), artifact["processed_video_path"])]
        assert Path(artifact["processed_video_path"]).read_bytes() == source.read_bytes()

    asyncio.run(run())


def test_render_budget_applies_to_fallback_and_is_reset(tmp_path, processor, monkeypatch):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source)
    fixture_video(intro, duration=2)
    real_run = processor.run_ffmpeg_with_progress
    observed = []

    async def track(cmd, operation, *args, **kwargs):
        if operation == "Однопроходная обработка видео":
            assert render_deadline.get() is not None
            # Simulate the failed attempt using almost all the shared budget.
            render_deadline.set(time.monotonic() + 40)
            return False
        observed.append((operation, remaining_render_seconds(kwargs.get("timeout"))))
        return await real_run(cmd, operation, *args, **kwargs)

    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name,
        )
        assert artifact and artifact["has_intro"]
        assert {operation for operation, _ in observed} >= {"Создание заставки", "Склейка"}
        assert all(0 < timeout <= 40 for _, timeout in observed)
        assert render_deadline.get() is None

    asyncio.run(run())


def test_exhausted_budget_prevents_subprocess_launch(processor, monkeypatch):
    async def forbidden(*args, **kwargs):
        pytest.fail("exhausted deadline started subprocess")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", forbidden)

    async def run():
        token = render_deadline.set(time.monotonic() - 1)
        try:
            assert not await processor.run_ffmpeg_with_progress(["ffmpeg"], "Склейка", timeout=None)
        finally:
            render_deadline.reset(token)

    asyncio.run(run())


@pytest.mark.parametrize("progress,expected", [
    (b"frame=1\nprogress=continue\nframe=60\nprogress=end\n", 60),
    (b"frame=N/A\nframe=60\nprogress=end\n", 60),
    (b"frame=60\nframe=N/A\nprogress=end\n", None),
    (b"frame=0\n", None),
    (b"frame=1801\n", None),
    (b"garbage\xff\n", None),
])
def test_intro_frame_count_parser(progress, expected):
    assert _parse_intro_frame_count(progress, 1801) == expected


def test_rejected_fast_cut_metadata_is_not_used_after_accurate_cut(
    tmp_path, processor, monkeypatch
):
    source, rejected = tmp_path / "source.mp4", tmp_path / "rejected.mp4"
    fixture_video(source, duration=14, rate=25, sar="4/3")
    fixture_video(rejected, duration=2, rate=15, size="160x90")
    calls = []

    async def reject(_src, dest, start, duration, **kwargs):
        calls.append("fast")
        shutil.copyfile(rejected, dest)
        info = await processor.get_video_info(dest, use_cache=False)
        assert info["fps"] == 15
        return False, start, 0

    real_accurate = processor.cut_video_accurate

    async def accurate(*args, **kwargs):
        calls.append("accurate")
        return await real_accurate(*args, **kwargs)

    monkeypatch.setattr(processor, "cut_video_fast", reject)
    monkeypatch.setattr(processor, "cut_video_accurate", accurate)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), clip_duration_seconds=10,
        )
        assert artifact and artifact["trim_applied"]
        assert calls == ["fast", "accurate"]
        assert artifact["duration"] == pytest.approx(10, abs=0.15)
        assert (artifact["width"], artifact["height"]) == (320, 180)
        assert artifact["processing_diagnostics"]["processed_metadata"]["fps"] == 25
        assert source.is_file() and rejected.is_file()

    asyncio.run(run())


@pytest.mark.parametrize("expire_budget", [False, True])
def test_intro_recovery_cannot_publish_plain_video_on_budget_exhaustion(
    tmp_path, processor, monkeypatch, expire_budget,
):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source)
    fixture_video(intro, duration=2)
    real_run = processor.run_ffmpeg_with_progress
    operations = []

    async def track(cmd, operation, *args, **kwargs):
        operations.append(operation)
        if operation == "Однопроходная обработка видео":
            assert render_deadline.get() is not None
            return False
        if operation == "Создание заставки":
            Path(cmd[-1]).write_bytes(b"partial")
            if expire_budget:
                render_deadline.set(time.monotonic() - 1)
            return False
        return await real_run(cmd, operation, *args, **kwargs)

    monkeypatch.setattr(processor, "run_ffmpeg_with_progress", track)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert operations == ["Однопроходная обработка видео", "Создание заставки"]
        assert render_deadline.get() is None
        assert source.is_file() and intro.is_file()
        if expire_budget:
            assert artifact is False
            assert set(tmp_path.iterdir()) == {source, intro}
        else:
            # Preserve the old policy for ordinary (non-budget) intro failures.
            assert artifact and not artifact["has_intro"]
            assert artifact["duration"] == pytest.approx(3, abs=0.15)

    asyncio.run(run())



@pytest.mark.parametrize("target_channels,expected_legacy", [(2, False), (6, True)])
def test_multichannel_source_respects_configured_output_layout(
    tmp_path, processor, monkeypatch, target_channels, expected_legacy,
):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source, duration=3, audio=True, channels=6)
    fixture_video(intro, duration=2)
    monkeypatch.setattr(processor, "target_channels", target_channels)
    calls = []
    real_concat = processor.concat_videos_safe

    async def track(*args, **kwargs):
        calls.append(True)
        return await real_concat(*args, **kwargs)

    monkeypatch.setattr(processor, "concat_videos_safe", track)

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact and artifact["has_intro"]
        assert calls == ([True] if expected_legacy else [])
        assert artifact["duration"] == pytest.approx(5, abs=0.15)
        result = await processor.get_video_info(artifact["processed_video_path"], use_cache=False)
        assert result["audio_channels"] == target_channels
        assert source.is_file() and intro.is_file()

    asyncio.run(run())
