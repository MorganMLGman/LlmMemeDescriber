import io
import logging
import os
import subprocess
import tempfile
from typing import Any, Dict, List, Optional

from webdav4.client import Client
from .constants import (PREVIEW_JPEG_QUALITY_VIDEO, TRANSCODE_AUDIO_CODEC, TRANSCODE_CRF, TRANSCODE_PRESET,
                        TRANSCODE_TIMEOUT, TRANSCODE_VIDEO_CODEC, VIDEO_EXTRACTION_TIMEOUT, VIDEO_FRAME_TIMESTAMP)

logger = logging.getLogger(__name__)

VAAPI_DEVICE = '/dev/dri/renderD128'
_TEST_SOURCE = ['-f', 'lavfi', '-i', 'testsrc=duration=0.1:size=320x240:rate=1']
_hw_cache: Dict[str, Optional[str]] = {}


def _encoder_test_cmd(encoder: str) -> List[str]:
    cmd = ['ffmpeg']
    if encoder == 'h264_vaapi':
        cmd += ['-vaapi_device', VAAPI_DEVICE]
    cmd += _TEST_SOURCE
    if encoder == 'h264_vaapi':
        cmd += ['-vf', 'format=nv12,hwupload']
    return cmd + ['-c:v', encoder, '-frames:v', '1', '-f', 'null', '-']


def _decoder_test_cmd(decoder: str) -> List[str]:
    cmd = ['ffmpeg', '-hide_banner']
    if decoder == 'vaapi':
        cmd += ['-vaapi_device', VAAPI_DEVICE]
    return cmd + ['-hwaccel', decoder, '-hwaccel_output_format', decoder, *_TEST_SOURCE, '-frames:v', '1', '-f', 'null', '-']


def _probe_hw(kind: str, list_cmd: List[str], candidates: Dict[str, str], test_cmd, lowercase: bool) -> Optional[str]:
    """First candidate that ffmpeg lists and that survives a real test run; result is cached per `kind`."""
    if kind in _hw_cache:
        return _hw_cache[kind]

    found = None
    try:
        listing = subprocess.run(list_cmd, capture_output=True, timeout=5, text=True, check=False)
        output = listing.stdout + listing.stderr
        if lowercase:
            output = output.lower()

        for name, label in candidates.items():
            if name not in output or (name.endswith('vaapi') and not os.path.exists(VAAPI_DEVICE)):
                continue
            try:
                test = subprocess.run(test_cmd(name), capture_output=True, timeout=5, check=False)
                if test.returncode == 0:
                    logger.info(f"GPU {kind} detected and verified: {name} ({label})")
                    found = name
                    break
                first_line = test.stderr.decode('utf-8', errors='ignore').split('\n')[0] or 'Unknown error'
                logger.debug(f"{kind.capitalize()} {name} not available: {first_line}")
            except Exception as e:
                logger.debug(f"Failed to test {name}: {e}")
    except Exception as e:
        logger.debug(f"GPU {kind} detection failed: {e}")

    _hw_cache[kind] = found
    return found


def _detect_hw_encoder() -> Optional[str]:
    """Hardware H.264 encoder: 'h264_nvenc' (NVIDIA), 'h264_qsv' (Intel), 'h264_vaapi' (AMD/Intel iGPU) or None."""
    return _probe_hw('encoder', ['ffmpeg', '-codecs'],
                     {'h264_nvenc': 'NVIDIA', 'h264_qsv': 'Intel Quick Sync', 'h264_vaapi': 'DRM/VAAPI'},
                     _encoder_test_cmd, lowercase=False)


def _detect_hw_decoder() -> Optional[str]:
    """Hardware decoder for frame extraction: 'cuda' (NVIDIA), 'qsv' (Intel), 'vaapi' (AMD/Intel iGPU) or None."""
    return _probe_hw('decoder', ['ffmpeg', '-hwaccels'],
                     {'cuda': 'NVIDIA NVDEC', 'qsv': 'Intel Quick Sync', 'vaapi': 'Intel/AMD VAAPI'},
                     _decoder_test_cmd, lowercase=True)


def initialize_gpu_detection():
    """Initialize GPU encoder/decoder detection at startup.
    
    This runs detection tests once and caches the results to avoid
    repeated testing on every transcoding operation.
    """
    logger.info("Initializing GPU hardware detection...")
    
    encoder = _detect_hw_encoder()
    if encoder:
        encoder_name = {
            'h264_nvenc': 'NVIDIA NVENC',
            'h264_qsv': 'Intel Quick Sync',
            'h264_vaapi': 'Intel/AMD VAAPI'
        }.get(encoder, encoder)
        logger.info(f"✓ Hardware encoder available: {encoder_name}")
    else:
        logger.info("✗ No hardware encoder available, will use CPU (libx264)")
    
    decoder = _detect_hw_decoder()
    if decoder:
        decoder_name = {
            'cuda': 'NVIDIA NVDEC',
            'qsv': 'Intel Quick Sync',
            'vaapi': 'Intel/AMD VAAPI'
        }.get(decoder, decoder)
        logger.info(f"✓ Hardware decoder available: {decoder_name}")
    else:
        logger.info("✗ No hardware decoder available, will use CPU decoding")
    
    logger.info("GPU hardware detection complete")


def _remote(path: str) -> str:
    """Absolute WebDAV path for `path`."""
    return path if str(path).startswith('/') else '/' + str(path).lstrip('/')


def _raise_storage_error(exc: Exception, remote: str, verb: str) -> None:
    """Translate a webdav4/httpx failure: "not found" becomes FileNotFoundError, anything else IOError."""
    message = str(exc).lower()
    if any(x in message for x in ('404', 'not found', 'does not exist', 'resource not found')) \
            or 'notfound' in exc.__class__.__name__.lower():
        raise FileNotFoundError(f"File not found: {remote}") from exc
    raise IOError(f"Failed to {verb} {remote}: {exc}") from exc


class WebDavStorage:
    def __init__(self, base_url: str, auth: Optional[tuple] = None):
        self.client = Client(base_url, auth=auth)

    def list_files(self, path: str, recursive: bool = False) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        entries = self.client.ls(path)
        for entry in entries:
            if isinstance(entry, dict):
                rel = entry.get('name') or entry.get('href')
                if rel is None:
                    continue
                rel = str(rel)
                full_path = rel if rel.startswith('/') else path.rstrip('/') + '/' + rel.lstrip('/')
                name = rel.rstrip('/').split('/')[-1]
                typ = entry.get('type') or entry.get('resource_type')
                is_dir = None
                if typ is not None:
                    is_dir = str(typ).lower() == 'directory'
            elif isinstance(entry, str):
                rel = entry
                full_path = rel if rel.startswith('/') else path.rstrip('/') + '/' + rel.lstrip('/')
                name = full_path.rstrip('/').split('/')[-1]
                is_dir = None
            else:
                continue

            if is_dir is None:
                is_dir = str(full_path).endswith('/')

            meta = {
                'path': full_path,
                'name': name,
                'is_dir': is_dir,
            }
            try:
                if isinstance(entry, dict):
                    for k in ('getlastmodified', 'modified', 'creationdate', 'getcreationdate', 'getcontentlength', 'size'):
                        if k in entry and entry.get(k) is not None:
                            if k == 'getcontentlength':
                                try:
                                    meta['size'] = int(entry.get(k))
                                except (ValueError, TypeError):
                                    meta['size'] = 0
                            else:
                                meta[k] = entry.get(k)
            except Exception:
                pass
            results.append(meta)

            if recursive and meta['is_dir']:
                try:
                    subresults = self.list_files(full_path, recursive=recursive)
                    results.extend(subresults)
                except Exception as exc:
                    logger.warning("Could not list %s, its files are missing from this listing: %s", full_path, exc)

        return results

    def download_file(self, path: str) -> bytes:
        remote = _remote(path)
        try:
            with self.client.open(remote, mode='rb') as f:
                data = f.read()
        except FileNotFoundError:
            raise
        except Exception as exc:
            _raise_storage_error(exc, remote, "download")
        if isinstance(data, str):
            return data.encode('utf-8')
        return data

    def stream_file(self, path: str, chunk_size: int = 2**22):
        """Stream file from WebDAV in chunks. Yields file_size first, then bytes chunks."""
        remote = _remote(path)
        from webdav4.stream import IterStream
        iter_stream = IterStream(self.client, self.client.join_url(remote), chunk_size=chunk_size)
        try:
            iter_stream.__enter__()
            yield iter_stream.size
            while True:
                chunk = iter_stream.read(chunk_size)
                if not chunk:
                    break
                yield chunk
        except FileNotFoundError:
            raise
        except Exception as exc:
            _raise_storage_error(exc, remote, "stream")
        finally:
            try:
                iter_stream.close()
            except Exception:
                pass

    def upload_fileobj(self, path: str, data: bytes, overwrite: bool = True) -> None:
        try:
            self.client.upload_fileobj(io.BytesIO(data), _remote(path), overwrite=overwrite)
        except FileNotFoundError:
            raise
        except Exception as exc:
            raise IOError(f"Failed to upload {path}: {exc}") from exc

    def open(self, path: str, mode: str = 'rb'):
        remote = _remote(path)
        return self.client.open(remote, mode=mode)

    def delete_file(self, path: str) -> None:
        """Delete a file from WebDAV storage."""
        remote = _remote(path)
        try:
            self.client.remove(remote)
        except FileNotFoundError:
            raise
        except Exception as exc:
            _raise_storage_error(exc, remote, "delete")

    def extract_video_frame(self, video_path: str, timestamp: float = VIDEO_FRAME_TIMESTAMP) -> bytes:
        """Extract frame from video file and return as JPEG bytes with GPU acceleration if available.

        Args:
            video_path: Path to video file on WebDAV
            timestamp: Timestamp in seconds to extract frame from (default from VIDEO_FRAME_TIMESTAMP)
                      Falls back to first frame (0s) if video is shorter than requested timestamp

        Returns:
            JPEG image bytes

        Raises:
            FileNotFoundError: If video file not found
            IOError: If ffmpeg processing fails
        """
        try:
            video_data = self.download_file(video_path)

            with tempfile.NamedTemporaryFile(suffix='.mp4', delete=False) as tmp_video:
                tmp_video.write(video_data)
                tmp_video_path = tmp_video.name

            with tempfile.NamedTemporaryFile(suffix='.jpg', delete=False) as tmp_frame:
                tmp_frame_path = tmp_frame.name

            try:
                hw_decoder = _detect_hw_decoder()

                def build_cmd(use_gpu: bool = False, ts: float = timestamp) -> list:
                    cmd = ['ffmpeg']

                    if use_gpu and hw_decoder:
                        if hw_decoder == 'cuda':
                            cmd.extend(['-hwaccel', 'cuda'])
                        elif hw_decoder == 'qsv':
                            cmd.extend(['-hwaccel', 'qsv'])
                        elif hw_decoder == 'vaapi':
                            cmd.extend(['-hwaccel', 'vaapi', '-hwaccel_device', '/dev/dri/renderD128'])

                    cmd.extend([
                        '-i', tmp_video_path,
                        '-ss', str(ts),
                        '-vframes', '1',
                        '-f', 'image2',
                        '-q:v', str(PREVIEW_JPEG_QUALITY_VIDEO),
                        '-y',
                        tmp_frame_path
                    ])
                    return cmd

                def run_ffmpeg(ts: float):
                    """GPU first when available; CPU when the GPU path fails on hwaccel."""
                    if hw_decoder:
                        logger.info(f"Extracting frame with GPU acceleration ({hw_decoder}) for {video_path}")
                        result = subprocess.run(build_cmd(use_gpu=True, ts=ts), capture_output=True,
                                                timeout=VIDEO_EXTRACTION_TIMEOUT, check=False)
                        if result.returncode == 0 or 'hwaccel' not in result.stderr.decode('utf-8', errors='ignore').lower():
                            return result
                        logger.warning(f"GPU decoding failed for {video_path}, falling back to CPU")
                    logger.info(f"Extracting frame with CPU for {video_path}")
                    return subprocess.run(build_cmd(use_gpu=False, ts=ts), capture_output=True,
                                          timeout=VIDEO_EXTRACTION_TIMEOUT, check=False)

                result = run_ffmpeg(timestamp)
                if result.returncode != 0:
                    error_msg = result.stderr.decode('utf-8', errors='ignore')
                    if 'Immediate exit requested' not in error_msg and 'Invalid' not in error_msg:
                        raise IOError(f"FFmpeg failed to extract frame: {error_msg}")
                    logger.info(f"Could not extract frame at {timestamp}s (video too short?), extracting first frame instead for {video_path}")
                    result = run_ffmpeg(0.0)
                    if result.returncode != 0:
                        error_msg = result.stderr.decode('utf-8', errors='ignore')
                        raise IOError(f"FFmpeg failed to extract even first frame: {error_msg}")

                with open(tmp_frame_path, 'rb') as f:
                    frame_data = f.read()

                if not frame_data:
                    raise IOError("FFmpeg produced no output")

                return frame_data

            finally:
                for leftover in (tmp_video_path, tmp_frame_path):
                    try:
                        os.unlink(leftover)
                    except OSError:
                        pass

        except FileNotFoundError:
            raise
        except subprocess.TimeoutExpired:
            raise IOError(f"FFmpeg timeout while processing {video_path}")
        except Exception as exc:
            raise IOError(f"Failed to extract video frame from {video_path}: {exc}") from exc

    def transcode_mkv_to_mp4(self, mkv_path: str) -> tuple[bytes, str]:
        """Transcode MKV video to MP4 format using FFmpeg with GPU acceleration.

        Args:
            mkv_path: Path to MKV file on WebDAV

        Returns:
            Tuple of (mp4_bytes, new_filename_with_mp4_extension)

        Raises:
            FileNotFoundError: If MKV file not found on WebDAV
            IOError: If transcoding fails or times out
        """
        try:
            # Download MKV file from WebDAV
            logger.info(f"Downloading MKV file: {mkv_path}")
            mkv_data = self.download_file(mkv_path)
            if mkv_data is None:
                raise FileNotFoundError(f"MKV file not found: {mkv_path}")

            logger.info(f"Downloaded {mkv_path} ({len(mkv_data)} bytes), starting transcode...")

            # Create temporary files for processing
            with tempfile.NamedTemporaryFile(suffix='.mkv', delete=False) as tmp_mkv:
                tmp_mkv.write(mkv_data)
                tmp_mkv_path = tmp_mkv.name

            # Generate output filename (.mkv -> .mp4)
            base_name = mkv_path.rsplit('.', 1)[0] if '.' in mkv_path else mkv_path
            new_filename = f"{base_name}.mp4"

            with tempfile.NamedTemporaryFile(suffix='.mp4', delete=False) as tmp_mp4:
                tmp_mp4_path = tmp_mp4.name

            try:
                # Detect GPU encoder, fallback to CPU
                hw_encoder = _detect_hw_encoder()

                def build_transcode_cmd(use_gpu: bool, encoder: Optional[str] = None) -> list[str]:
                    """Build FFmpeg transcode command with or without GPU acceleration."""
                    cmd = ['ffmpeg']
                    
                    # VAAPI needs device initialization BEFORE input
                    if use_gpu and encoder == 'h264_vaapi':
                        cmd.extend(['-vaapi_device', '/dev/dri/renderD128'])
                    
                    cmd.extend(['-i', tmp_mkv_path])
                    
                    if use_gpu and encoder == 'h264_nvenc':
                        # NVIDIA GPU - no preset or CRF with NVENC, use -rc and -cq instead
                        cmd.extend([
                            '-c:v', 'h264_nvenc',
                            '-rc', 'vbr',  # Variable bitrate
                            '-cq', '25',   # Quality (0-51, lower=higher quality)
                        ])
                    elif use_gpu and encoder == 'h264_qsv':
                        # Intel Quick Sync
                        cmd.extend([
                            '-c:v', 'h264_qsv',
                            '-q', '25',    # Quality (1-51, lower=higher quality)
                        ])
                    elif use_gpu and encoder == 'h264_vaapi':
                        # Generic VAAPI (AMD, Intel integrated)
                        cmd.extend([
                            '-vf', 'format=nv12,hwupload',
                            '-c:v', 'h264_vaapi',
                            '-qp', '25',    # Quality for VAAPI (constant QP mode)
                        ])
                    else:
                        # Fallback to CPU encoding
                        cmd.extend([
                            '-c:v', TRANSCODE_VIDEO_CODEC,
                            '-crf', str(TRANSCODE_CRF),
                            '-preset', TRANSCODE_PRESET,
                        ])
                    
                    # Add audio codec and streaming flags
                    cmd.extend([
                        '-c:a', TRANSCODE_AUDIO_CODEC,
                        '-movflags', '+faststart',  # Enable streaming
                        '-y',  # Overwrite output
                        tmp_mp4_path
                    ])
                    return cmd

                # Try with GPU acceleration first if available
                result = None
                if hw_encoder:
                    logger.info(f"Using {hw_encoder} GPU acceleration")
                    cmd = build_transcode_cmd(use_gpu=True, encoder=hw_encoder)
                    logger.info(f"Running FFmpeg transcode command: {' '.join(cmd)}")
                    result = subprocess.run(
                        cmd,
                        capture_output=True,
                        timeout=TRANSCODE_TIMEOUT,
                        check=False
                    )

                    # If GPU fails, fall back to CPU
                    if result.returncode != 0:
                        error_msg = result.stderr.decode('utf-8', errors='ignore')
                        # Check for GPU-related errors
                        if any(err in error_msg.lower() for err in ['cannot load', 'hwaccel', 'cuda', 'nvenc', 'qsv', 'vaapi', 'no device']):
                            logger.warning(f"GPU encoding with {hw_encoder} failed, falling back to CPU: {error_msg[:200]}")
                            result = None  # Reset to try CPU

                # Try with CPU if GPU not available or failed
                if result is None:
                    logger.info("Using CPU encoding (libx264)")
                    cmd = build_transcode_cmd(use_gpu=False)
                    logger.info(f"Running FFmpeg transcode command: {' '.join(cmd)}")
                    result = subprocess.run(
                        cmd,
                        capture_output=True,
                        timeout=TRANSCODE_TIMEOUT,
                        check=False
                    )

                if result.returncode != 0:
                    error_msg = result.stderr.decode('utf-8', errors='ignore')
                    raise IOError(f"FFmpeg transcoding failed (exit code {result.returncode}): {error_msg}")

                # Read transcoded MP4
                with open(tmp_mp4_path, 'rb') as f:
                    mp4_data = f.read()

                if not mp4_data:
                    raise IOError("FFmpeg produced no output")

                logger.info(f"Successfully transcoded {mkv_path} to MP4 ({len(mp4_data)} bytes)")
                return mp4_data, new_filename

            finally:
                # Cleanup temp files
                for path in [tmp_mkv_path, tmp_mp4_path]:
                    try:
                        os.unlink(path)
                    except OSError:
                        pass

        except FileNotFoundError:
            raise
        except subprocess.TimeoutExpired:
            raise IOError(f"Transcoding timeout for {mkv_path} (>{TRANSCODE_TIMEOUT}s)")
        except Exception as exc:
            raise IOError(f"Failed to transcode {mkv_path}: {exc}") from exc