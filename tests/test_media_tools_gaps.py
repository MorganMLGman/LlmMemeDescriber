"""media_tools without ffmpeg: hardware probing, GPU command building and fallbacks, with `subprocess.run` faked.

No real ffmpeg is needed (or used): the fakes raise and return what `subprocess.run` really does.
"""
import logging
import os
import subprocess
from types import SimpleNamespace

import pytest

from llm_memedescriber import media_tools


@pytest.fixture(autouse=True)
def fresh_hardware_cache(monkeypatch):
    monkeypatch.setattr(media_tools, "_hw_cache", {})


def probe_run(listing, verdicts=None, listing_error=None):
    """A fake `subprocess.run` for the probes. `listing` is the output of the list command; `verdicts` maps an
    encoder/decoder name to a returncode, a stderr line or an exception to raise from its test run."""
    verdicts = verdicts or {}

    def run(cmd, *args, **kwargs):
        run.commands.append(cmd)
        if cmd[1] in ("-codecs", "-hwaccels"):
            if listing_error:
                raise listing_error
            return SimpleNamespace(stdout=listing, stderr="", returncode=0)
        name = next(token for token in cmd if token in verdicts or token.startswith(("h264_", "cuda", "qsv", "vaapi")))
        verdict = verdicts.get(name, (0, b""))
        if isinstance(verdict, Exception):
            raise verdict
        return SimpleNamespace(returncode=verdict[0], stderr=verdict[1], stdout=b"")
    run.commands = []
    return run


def probe(monkeypatch, run, kind="encoder"):
    monkeypatch.setattr(subprocess, "run", run)
    return media_tools._detect_hw_encoder() if kind == "encoder" else media_tools._detect_hw_decoder()


# ---- test command lines ----

def test_the_vaapi_encoder_test_names_the_device_and_uploads_frames():
    cmd = media_tools._encoder_test_cmd("h264_vaapi")

    assert cmd[cmd.index("-vaapi_device") + 1] == media_tools.VAAPI_DEVICE
    assert cmd[cmd.index("-vf") + 1] == "format=nv12,hwupload" and cmd[cmd.index("-c:v") + 1] == "h264_vaapi"


@pytest.mark.parametrize("encoder", ["h264_nvenc", "h264_qsv"])
def test_other_encoder_tests_need_neither_device_nor_upload(encoder):
    cmd = media_tools._encoder_test_cmd(encoder)

    assert "-vaapi_device" not in cmd and "-vf" not in cmd and cmd[cmd.index("-c:v") + 1] == encoder


def test_the_vaapi_decoder_test_names_the_device():
    cmd = media_tools._decoder_test_cmd("vaapi")

    assert cmd[cmd.index("-vaapi_device") + 1] == media_tools.VAAPI_DEVICE
    assert cmd[cmd.index("-hwaccel") + 1] == "vaapi"


@pytest.mark.parametrize("decoder", ["cuda", "qsv"])
def test_other_decoder_tests_name_no_device(decoder):
    cmd = media_tools._decoder_test_cmd(decoder)

    assert "-vaapi_device" not in cmd and cmd[cmd.index("-hwaccel") + 1] == decoder


# ---- probing ----

def test_the_first_listed_encoder_that_passes_its_test_wins(monkeypatch):
    run = probe_run("... h264_nvenc ... h264_qsv ...")

    assert probe(monkeypatch, run) == "h264_nvenc"
    assert not any("h264_qsv" in cmd for cmd in run.commands)  # nothing more is tried


def test_an_encoder_that_is_listed_but_fails_its_test_is_skipped(monkeypatch, caplog):
    run = probe_run("h264_nvenc h264_qsv", {"h264_nvenc": (1, b"Cannot load libcuda.so.1\nmore")})

    with caplog.at_level(logging.DEBUG, logger=media_tools.logger.name):
        assert probe(monkeypatch, run) == "h264_qsv"

    assert "Cannot load libcuda.so.1" in caplog.text and "more" not in caplog.text


def test_a_failed_test_without_any_message_is_reported_as_unknown(monkeypatch, caplog):
    with caplog.at_level(logging.DEBUG, logger=media_tools.logger.name):
        assert probe(monkeypatch, probe_run("h264_nvenc", {"h264_nvenc": (1, b"")})) is None

    assert "Unknown error" in caplog.text


def test_an_encoder_that_is_not_listed_is_not_even_tested(monkeypatch):
    run = probe_run("only libx264 here")

    assert probe(monkeypatch, run) is None
    assert len(run.commands) == 1  # just the listing


def test_vaapi_is_skipped_when_there_is_no_render_device(monkeypatch):
    real_exists = os.path.exists
    monkeypatch.setattr(os.path, "exists", lambda path: False if path == media_tools.VAAPI_DEVICE else real_exists(path))
    run = probe_run("h264_vaapi")

    assert probe(monkeypatch, run) is None
    assert len(run.commands) == 1


def test_a_test_run_that_times_out_moves_on_to_the_next_candidate(monkeypatch, caplog):
    run = probe_run("h264_nvenc h264_qsv", {"h264_nvenc": subprocess.TimeoutExpired("ffmpeg", 5)})

    with caplog.at_level(logging.DEBUG, logger=media_tools.logger.name):
        assert probe(monkeypatch, run) == "h264_qsv"

    assert "Failed to test h264_nvenc" in caplog.text


def test_a_missing_ffmpeg_means_no_hardware_and_is_remembered(monkeypatch, caplog):
    run = probe_run("", listing_error=FileNotFoundError("ffmpeg"))

    with caplog.at_level(logging.DEBUG, logger=media_tools.logger.name):
        assert probe(monkeypatch, run) is None

    assert "GPU encoder detection failed" in caplog.text
    assert media_tools._hw_cache == {"encoder": None}
    assert probe(monkeypatch, probe_run("h264_nvenc")) is None  # cached: the next call does not look again


def test_a_found_encoder_is_cached(monkeypatch):
    assert probe(monkeypatch, probe_run("h264_qsv")) == "h264_qsv"

    def never_called(*args, **kwargs):
        raise AssertionError("the cache should answer")
    assert probe(monkeypatch, never_called) == "h264_qsv"


def test_encoder_and_decoder_results_are_cached_separately(monkeypatch):
    assert probe(monkeypatch, probe_run("h264_qsv"), "encoder") == "h264_qsv"
    assert probe(monkeypatch, probe_run("cuda"), "decoder") == "cuda"
    assert media_tools._hw_cache == {"encoder": "h264_qsv", "decoder": "cuda"}


def test_decoder_names_are_matched_case_insensitively_but_encoder_names_are_not(monkeypatch):
    assert probe(monkeypatch, probe_run("Hardware acceleration methods:\nCUDA\nvaapi"), "decoder") == "cuda"
    assert probe(monkeypatch, probe_run("H264_NVENC"), "encoder") is None


def test_the_decoder_candidates_are_tried_in_order(monkeypatch):
    run = probe_run("cuda\nqsv\nvaapi", {"cuda": (1, b"no cuda")})

    assert probe(monkeypatch, run, "decoder") == "qsv"


# ---- startup report ----

@pytest.mark.parametrize("encoder, decoder, expected", [
    ("h264_nvenc", "cuda", ["Hardware encoder available: NVIDIA NVENC", "Hardware decoder available: NVIDIA NVDEC"]),
    ("h264_qsv", "qsv", ["Hardware encoder available: Intel Quick Sync", "Hardware decoder available: Intel Quick Sync"]),
    ("h264_vaapi", "vaapi", ["Hardware encoder available: Intel/AMD VAAPI", "Hardware decoder available: Intel/AMD VAAPI"]),
    ("h264_other", "other", ["Hardware encoder available: h264_other", "Hardware decoder available: other"]),
    (None, None, ["No hardware encoder available, will use CPU (libx264)", "No hardware decoder available, will use CPU decoding"]),
])
def test_the_startup_report_names_what_was_found(monkeypatch, caplog, encoder, decoder, expected):
    monkeypatch.setattr(media_tools, "_detect_hw_encoder", lambda: encoder)
    monkeypatch.setattr(media_tools, "_detect_hw_decoder", lambda: decoder)

    with caplog.at_level(logging.INFO, logger=media_tools.logger.name):
        media_tools.initialize_gpu_detection()

    for line in expected:
        assert line in caplog.text
    assert "GPU hardware detection complete" in caplog.text


# ---- frame extraction with a hardware decoder ----

def extractor(results):
    """A fake `subprocess.run` answering with `results` in turn; the last one that succeeds writes the frame."""
    results = list(results)

    def run(cmd, *args, **kwargs):
        run.commands.append(cmd)
        returncode, stderr = results.pop(0)
        if returncode == 0:
            with open(cmd[-1], "wb") as f:
                f.write(b"frame")
        return SimpleNamespace(returncode=returncode, stderr=stderr)
    run.commands = []
    return run


@pytest.mark.parametrize("decoder, expected", [
    ("cuda", ["-hwaccel", "cuda"]),
    ("qsv", ["-hwaccel", "qsv"]),
    ("vaapi", ["-hwaccel", "vaapi", "-hwaccel_device", "/dev/dri/renderD128"]),
])
def test_a_frame_is_decoded_on_the_gpu_when_there_is_one(monkeypatch, decoder, expected):
    monkeypatch.setattr(media_tools, "_detect_hw_decoder", lambda: decoder)
    run = extractor([(0, b"")])
    monkeypatch.setattr(subprocess, "run", run)

    assert media_tools.extract_video_frame(b"video") == b"frame"

    (cmd,) = run.commands
    assert cmd[1:1 + len(expected)] == expected and cmd.index("-i") > len(expected)


def test_a_decoder_this_code_does_not_know_adds_no_hardware_arguments(monkeypatch):
    monkeypatch.setattr(media_tools, "_detect_hw_decoder", lambda: "future-accelerator")
    run = extractor([(0, b"")])
    monkeypatch.setattr(subprocess, "run", run)

    assert media_tools.extract_video_frame(b"video") == b"frame"

    assert "-hwaccel" not in run.commands[0]


def test_a_gpu_decoding_problem_falls_back_to_cpu_decoding(monkeypatch):
    monkeypatch.setattr(media_tools, "_detect_hw_decoder", lambda: "cuda")
    run = extractor([(1, b"Device setup failed for decoder: hwaccel error"), (0, b"")])
    monkeypatch.setattr(subprocess, "run", run)

    assert media_tools.extract_video_frame(b"video") == b"frame"

    gpu, cpu = run.commands
    assert "-hwaccel" in gpu and "-hwaccel" not in cpu


def test_an_ordinary_failure_on_the_gpu_path_is_not_retried_on_the_cpu(monkeypatch):
    monkeypatch.setattr(media_tools, "_detect_hw_decoder", lambda: "qsv")
    run = extractor([(1, b"moov atom not found")])
    monkeypatch.setattr(subprocess, "run", run)

    with pytest.raises(IOError, match="moov atom not found"):
        media_tools.extract_video_frame(b"video")

    assert len(run.commands) == 1


def test_a_short_video_on_the_gpu_path_retries_the_first_frame_with_the_gpu_again(monkeypatch):
    monkeypatch.setattr(media_tools, "_detect_hw_decoder", lambda: "cuda")
    run = extractor([(1, b"Invalid timestamp"), (0, b"")])
    monkeypatch.setattr(subprocess, "run", run)

    assert media_tools.extract_video_frame(b"video", timestamp=99.0) == b"frame"

    long_seek, first_frame = run.commands
    assert long_seek[long_seek.index("-ss") + 1] == "99.0" and first_frame[first_frame.index("-ss") + 1] == "0.0"
    assert "-hwaccel" in first_frame


# ---- transcoding ----

@pytest.fixture
def transcodes(monkeypatch):
    """Records the transcode commands; every run succeeds and writes some output."""
    commands = []

    def run(cmd, *args, **kwargs):
        commands.append(cmd)
        with open(cmd[-1], "wb") as f:
            f.write(b"mp4")
        return SimpleNamespace(returncode=0, stderr=b"")
    monkeypatch.setattr(subprocess, "run", run)
    return commands


def test_transcoding_on_intel_quick_sync_asks_for_its_quality_option(monkeypatch, transcodes):
    monkeypatch.setattr(media_tools, "_detect_hw_encoder", lambda: "h264_qsv")

    assert media_tools.transcode_mkv_to_mp4(b"mkv") == b"mp4"

    cmd, = transcodes
    assert cmd[cmd.index("-c:v") + 1] == "h264_qsv" and cmd[cmd.index("-q") + 1] == "25"
    assert "-crf" not in cmd


def test_transcoding_on_vaapi_initialises_the_device_before_the_input(monkeypatch, transcodes):
    monkeypatch.setattr(media_tools, "_detect_hw_encoder", lambda: "h264_vaapi")

    media_tools.transcode_mkv_to_mp4(b"mkv")

    cmd, = transcodes
    assert cmd.index("-vaapi_device") < cmd.index("-i")
    assert cmd[cmd.index("-vf") + 1] == "format=nv12,hwupload" and cmd[cmd.index("-qp") + 1] == "25"


def test_transcoding_on_nvidia_uses_variable_bitrate_with_a_quality_target(monkeypatch, transcodes):
    monkeypatch.setattr(media_tools, "_detect_hw_encoder", lambda: "h264_nvenc")

    media_tools.transcode_mkv_to_mp4(b"mkv")

    cmd, = transcodes
    assert cmd[cmd.index("-rc") + 1] == "vbr" and cmd[cmd.index("-cq") + 1] == "25"


def test_transcoding_on_the_cpu_uses_the_configured_codec_quality_and_preset(monkeypatch, transcodes):
    monkeypatch.setattr(media_tools, "_detect_hw_encoder", lambda: None)

    media_tools.transcode_mkv_to_mp4(b"mkv")

    cmd, = transcodes
    assert cmd[cmd.index("-c:v") + 1] == media_tools.TRANSCODE_VIDEO_CODEC
    assert cmd[cmd.index("-crf") + 1] == str(media_tools.TRANSCODE_CRF)
    assert cmd[cmd.index("-preset") + 1] == media_tools.TRANSCODE_PRESET


def test_a_temp_file_that_cannot_be_removed_does_not_fail_the_transcode(monkeypatch, transcodes):
    monkeypatch.setattr(media_tools, "_detect_hw_encoder", lambda: None)
    real_unlink = os.unlink

    def refuse(path):
        raise OSError("busy")
    monkeypatch.setattr(os, "unlink", refuse)
    try:
        assert media_tools.transcode_mkv_to_mp4(b"mkv") == b"mp4"
    finally:
        monkeypatch.setattr(os, "unlink", real_unlink)
        for leftover in (transcodes[0][transcodes[0].index("-i") + 1], transcodes[0][-1]):
            real_unlink(leftover)  # the fake could not clean up after itself, the test does
