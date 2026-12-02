"""ffmpeg work on in-memory media, with subprocess faked: command flow, fallbacks, error mapping and cleanup."""
import os
import subprocess

import pytest

from llm_memedescriber import media_tools


@pytest.fixture(autouse=True)
def cpu_only(monkeypatch):
    """No GPU probing: the tests fake `subprocess.run` and must see exactly the extraction/transcode commands."""
    monkeypatch.setattr(media_tools, '_detect_hw_decoder', lambda: None)
    monkeypatch.setattr(media_tools, '_detect_hw_encoder', lambda: None)


def test_extract_video_frame_success(monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        # Only create output file for actual ffmpeg extraction commands (contains -y)
        if '-y' in cmd and len(cmd) > 0:
            tmp_frame = cmd[-1]
            with open(tmp_frame, 'wb') as f:
                f.write(b'jpeg-data')
        class R:
            returncode = 0
            stderr = b''
        return R()
    monkeypatch.setattr(subprocess, 'run', fake_run)
    out = media_tools.extract_video_frame(b'video-data', timestamp=1.0, label='video.mp4')
    assert out == b'jpeg-data'


def test_extract_video_frame_fallback_on_short_video(monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        fake_run.calls += 1
        if fake_run.calls == 1:
            class R:
                returncode = 1
                stderr = b'Immediate exit requested'
            return R()
        else:
            # Only create output file for actual ffmpeg extraction commands (contains -y)
            if '-y' in cmd and len(cmd) > 0:
                tmp_frame = cmd[-1]
                with open(tmp_frame, 'wb') as f:
                    f.write(b'jpeg-fallback')
            class R:
                returncode = 0
                stderr = b''
            return R()
    fake_run.calls = 0
    monkeypatch.setattr(subprocess, 'run', fake_run)
    out = media_tools.extract_video_frame(b'video-data', timestamp=10.0, label='short.mp4')
    assert out == b'jpeg-fallback'


def test_extract_video_frame_fallback_fails_raises(monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        fake_run.calls += 1
        if fake_run.calls == 1:
            class R:
                returncode = 1
                stderr = b'Immediate exit requested'
            return R()
        else:
            class R:
                returncode = 1
                stderr = b'fallback fail'
            return R()
    fake_run.calls = 0
    monkeypatch.setattr(subprocess, 'run', fake_run)
    with pytest.raises(IOError):
        media_tools.extract_video_frame(b'video-data', timestamp=10.0, label='short.mp4')


def test_extract_video_frame_timeout_raises(monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        raise subprocess.TimeoutExpired(cmd, kwargs.get('timeout', 1))
    monkeypatch.setattr(subprocess, 'run', fake_run)
    with pytest.raises(IOError):
        media_tools.extract_video_frame(b'video-data', timestamp=1.0, label='video.mp4')


def test_extract_video_frame_no_output_raises(monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        class R:
            returncode = 0
            stderr = b''
        return R()
    monkeypatch.setattr(subprocess, 'run', fake_run)
    with pytest.raises(IOError):
        media_tools.extract_video_frame(b'video-data', timestamp=1.0, label='video.mp4')


def test_extract_video_frame_ffmpeg_non_immediate_failure_raises(monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        class R:
            returncode = 1
            stderr = b'unsupported codec or file'
        return R()
    monkeypatch.setattr(subprocess, 'run', fake_run)
    with pytest.raises(IOError) as excinfo:
        media_tools.extract_video_frame(b'video-data', timestamp=1.0, label='video.mp4')
    assert 'Failed to extract video frame' in str(excinfo.value)
    assert 'FFmpeg failed to extract frame' in str(excinfo.value)


def test_extract_video_frame_unlink_exceptions_are_swallowed(monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        # Only create output file for actual ffmpeg extraction commands (contains -y)
        if '-y' in cmd and len(cmd) > 0:
            tmp_frame = cmd[-1]
            with open(tmp_frame, 'wb') as f:
                f.write(b'jpeg-ok')
        class R:
            returncode = 0
            stderr = b''
        return R()
    monkeypatch.setattr(subprocess, 'run', fake_run)

    import os
    orig_unlink = os.unlink
    def bad_unlink(path):
        raise OSError('unlink fail')
    monkeypatch.setattr(os, 'unlink', bad_unlink)

    out = media_tools.extract_video_frame(b'video-data', timestamp=1.0, label='video.mp4')
    assert out == b'jpeg-ok'

    monkeypatch.setattr(os, 'unlink', orig_unlink)


class Completed:
    def __init__(self, returncode=0, stderr=b''):
        self.returncode = returncode
        self.stderr = stderr


def writes_output(content):
    """A fake `subprocess.run` that writes `content` to the output path (the last argument) like ffmpeg does."""
    def run(cmd, *args, **kwargs):
        run.commands.append(cmd)
        with open(cmd[-1], 'wb') as f:
            f.write(content)
        return Completed()
    run.commands = []
    return run


def test_transcode_returns_the_mp4_bytes_and_cleans_up_its_temp_files(monkeypatch):
    run = writes_output(b'mp4-bytes')
    monkeypatch.setattr(subprocess, 'run', run)

    assert media_tools.transcode_mkv_to_mp4(b'mkv-bytes', label='clip.mkv') == b'mp4-bytes'

    cmd = run.commands[0]
    assert cmd[0] == 'ffmpeg' and '-movflags' in cmd and '+faststart' in cmd
    assert not os.path.exists(cmd[cmd.index('-i') + 1]) and not os.path.exists(cmd[-1])


def test_transcode_uses_the_hardware_encoder_when_there_is_one(monkeypatch):
    monkeypatch.setattr(media_tools, '_detect_hw_encoder', lambda: 'h264_nvenc')
    run = writes_output(b'mp4')
    monkeypatch.setattr(subprocess, 'run', run)

    media_tools.transcode_mkv_to_mp4(b'mkv')

    assert 'h264_nvenc' in run.commands[0]


def test_transcode_falls_back_to_the_cpu_when_the_gpu_encoder_fails(monkeypatch):
    monkeypatch.setattr(media_tools, '_detect_hw_encoder', lambda: 'h264_vaapi')
    calls = []

    def run(cmd, *args, **kwargs):
        calls.append(cmd)
        if len(calls) == 1:
            return Completed(1, b'Cannot load libva: no device')
        with open(cmd[-1], 'wb') as f:
            f.write(b'cpu-mp4')
        return Completed()
    monkeypatch.setattr(subprocess, 'run', run)

    assert media_tools.transcode_mkv_to_mp4(b'mkv') == b'cpu-mp4'
    assert 'h264_vaapi' in calls[0] and media_tools.TRANSCODE_VIDEO_CODEC in calls[1]


def test_transcode_does_not_retry_on_the_cpu_for_an_ordinary_failure(monkeypatch):
    monkeypatch.setattr(media_tools, '_detect_hw_encoder', lambda: 'h264_nvenc')
    calls = []

    def run(cmd, *args, **kwargs):
        calls.append(cmd)
        return Completed(1, b'Invalid data found when processing input')
    monkeypatch.setattr(subprocess, 'run', run)

    with pytest.raises(IOError, match='Invalid data'):
        media_tools.transcode_mkv_to_mp4(b'broken')
    assert len(calls) == 1


def test_transcode_failure_names_the_file(monkeypatch):
    monkeypatch.setattr(subprocess, 'run', lambda cmd, *a, **k: Completed(1, b'boom'))

    with pytest.raises(IOError, match='clip.mkv'):
        media_tools.transcode_mkv_to_mp4(b'mkv', label='clip.mkv')


def test_transcode_timeout_is_an_ioerror(monkeypatch):
    def run(cmd, *args, **kwargs):
        raise subprocess.TimeoutExpired(cmd, 1)
    monkeypatch.setattr(subprocess, 'run', run)

    with pytest.raises(IOError, match='timeout'):
        media_tools.transcode_mkv_to_mp4(b'mkv', label='clip.mkv')


def test_transcode_with_empty_output_is_an_ioerror(monkeypatch):
    monkeypatch.setattr(subprocess, 'run', writes_output(b''))

    with pytest.raises(IOError, match='no output'):
        media_tools.transcode_mkv_to_mp4(b'mkv')
