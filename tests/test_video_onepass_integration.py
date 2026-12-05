"""Integration coverage for the opt-in route, including the untouched legacy fallback."""
import asyncio
import shutil
import subprocess
from pathlib import Path

import pytest

from app.video_processor import VideoProcessor, config

pytestmark = pytest.mark.skipif(
    not shutil.which("ffmpeg") or not shutil.which("ffprobe"),
    reason="FFmpeg and FFprobe required",
)


def fixture_video(path, *, size="320x180", duration=3, audio=False, rate=30):
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
           "-f", "lavfi", "-i", f"testsrc2=size={size}:rate={rate}:duration={duration}"]
    if audio:
        cmd += ["-f", "lavfi", "-i", f"sine=frequency=997:sample_rate=48000:duration={duration}",
                "-c:a", "aac", "-ac", "2"]
    else:
        cmd += ["-an"]
    cmd += ["-c:v", "libx264", "-threads", "1", "-g", str(rate),
            "-pix_fmt", "yuv420p", str(path)]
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

    async def run():
        artifact = await processor.build_processed_video(
            input_file_path=str(source), add_intro=True,
            intro_name_horizontal=intro.name, clip_duration_seconds=10,
        )
        assert artifact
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


@pytest.mark.parametrize("reason", ["disabled", "unsupported_fps", "render_failed", "no_intro"])
def test_onepass_legacy_fallback(tmp_path, processor, monkeypatch, reason):
    source, intro = tmp_path / "source.mp4", tmp_path / "intro.mp4"
    fixture_video(source)
    fixture_video(intro, size="160x90", duration=2, rate=15 if reason == "unsupported_fps" else 30)
    calls = []
    real = processor.run_ffmpeg_with_progress

    async def track(cmd, operation, *args, **kwargs):
        if operation == "Однопроходная обработка видео":
            calls.append(operation)
            if reason == "render_failed":
                Path(cmd[-1]).write_bytes(b"partial")
                return False
        return await real(cmd, operation, *args, **kwargs)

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
        assert len(calls) == (1 if reason == "render_failed" else 0)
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
