"""Global constants for file type definitions."""
import os
from urllib.parse import unquote

IMAGE_EXTENSIONS = {"jpg", "jpeg", "png", "webp", "gif", "bmp", "tiff"}
VIDEO_EXTENSIONS = {"mp4", "webm", "mov", "mkv", "avi", "flv"}
SUPPORTED_EXTENSIONS = IMAGE_EXTENSIONS | VIDEO_EXTENSIONS

# Scratch space: the search index (rebuilt from the database at every start) and a generated self-signed certificate.
# Nothing in it has to survive a restart; mount a volume to keep the certificate stable between restarts.
DATA_DIR = os.environ.get("DATA_DIR") or "/data"
INDEX_DIR = os.path.join(DATA_DIR, "whoosh_index")

# Thumbnail widths the server will make: a requested size is rounded up to one of these, so the object store
# holds a bounded number of previews per meme.
PREVIEW_SIZES = (200, 400, 600, 800, 1200)
PREVIEW_SIZE = 400
PREVIEW_JPEG_QUALITY_IMAGE = 40
PREVIEW_JPEG_QUALITY_VIDEO = 8

VIDEO_FRAME_TIMESTAMP = 1.0
VIDEO_EXTRACTION_TIMEOUT = 30

# Transcoding settings
TRANSCODE_VIDEO_CODEC = 'libx264'
TRANSCODE_AUDIO_CODEC = 'aac'
TRANSCODE_CRF = 23  # Constant Rate Factor (18-28, lower=higher quality, 20=high quality for small files)
TRANSCODE_PRESET = 'fast'  # Encoding speed (fast/medium/slow)
TRANSCODE_TIMEOUT = 180  # 3 minutes maximum (GPU should be much faster, CPU fallback gets more time for larger files)

MAX_FILENAME_LENGTH = 255
MIN_SEARCH_QUERY_LENGTH = 2

DEFAULT_LIST_LIMIT = 10000
DEFAULT_SEARCH_LIMIT = 50
DEFAULT_OFFSET = 0

MAX_DB_RETRY_ATTEMPTS = 3
INITIAL_DB_BACKOFF = 0.1

BATCH_PROCESS_WORKERS = 3
DUPLICATE_THRESHOLD = 15

DEFAULT_PREVIEW_WORKERS = 8

CERT_REGENERATION_THRESHOLD_DAYS = 30

# CA bundles that distributions export as SSL_CERT_FILE: they are not a server certificate and are ignored as one.
SYSTEM_DEFAULT_SSL_PATHS = frozenset({
    "/etc/ssl/certs/ca-certificates.crt",  # Debian/Ubuntu
    "/etc/pki/tls/certs/ca-bundle.crt",    # CentOS/RHEL
    "/etc/ssl/certs/ca-bundle.crt",        # OpenSUSE
    "/etc/ssl/ca-bundle.pem",              # OpenSUSE
})

def get_extension(filename: str) -> str:
    """Extract file extension safely.

    Strips surrounding whitespace and treats leading-dot filenames (e.g. ".hiddenfile")
    as having no extension.
    """
    name = str(filename).strip().lower()
    idx = name.rfind('.')
    if idx <= 0:
        return ''
    return name[idx+1:]



_MIME_TYPES = {
    'jpg': 'image/jpeg',
    'jpeg': 'image/jpeg',
    'png': 'image/png',
    'webp': 'image/webp',
    'gif': 'image/gif',
    'bmp': 'image/bmp',
    'tiff': 'image/tiff',
    'mp4': 'video/mp4',
    'webm': 'video/webm',
    'mov': 'video/quicktime',
    'mkv': 'video/x-matroska',
    'avi': 'video/x-msvideo',
    'flv': 'video/x-flv',
}


def get_mime_type(ext: str) -> str:
    """MIME type for a file extension (without the dot)."""
    return _MIME_TYPES.get(ext.lower(), 'application/octet-stream')


def is_supported(filename: str) -> bool:
    """Check if file format is supported."""
    ext = get_extension(filename)
    return ext in SUPPORTED_EXTENSIONS


def is_image(filename: str) -> bool:
    """Check if file is an image."""
    ext = get_extension(filename)
    return ext in IMAGE_EXTENSIONS


def is_video(filename: str) -> bool:
    """Check if file is a video."""
    ext = get_extension(filename)
    return ext in VIDEO_EXTENSIONS


def is_meme_id(value: object) -> bool:
    """Whether `value` has the shape of a meme id: the 64 lowercase hex characters of a SHA-256."""
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def sanitize_filename(filename: str) -> str:
    """Sanitize filename to prevent path traversal attacks.
    
    Decodes URL-encoded characters (for Polish characters and spaces).
    Removes leading slashes, dots, and backslashes.
    Allows UTF-8 characters, spaces, alphanumeric, dash, underscore, dot (for extension).
    """
    filename = unquote(filename)
    
    sanitized = filename.split('/')[-1].split('\\')[-1]
    
    sanitized = sanitized.lstrip('.' + '/\\')
    
    if len(sanitized) > MAX_FILENAME_LENGTH:
        raise ValueError(f"Invalid filename: exceeds maximum length of {MAX_FILENAME_LENGTH}")
    
    dangerous_chars = set('<>:"|?*\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f')
    sanitized = ''.join(c for c in sanitized if c not in dangerous_chars)
    
    if not sanitized:
        raise ValueError("Invalid filename: empty after sanitization")
    
    return sanitized

MAX_CONCURRENT_MUTATIONS = 8  # operations per process that create/delete memes and touch the object store at once
MIGRATION_LOCK_KEY = 0x4D454D46  # advisory-lock id held while migrating: instances starting together take turns
SYNC_LOCK_KEY = 0x4D454D45  # advisory-lock id of the sync cycle: one instance at a time runs it
MAX_UPLOAD_BYTES = 100 * 1024 * 1024
MAX_UPLOAD_FILES = 50  # files per POST /memes: each one costs hashing, a frame decode and several DB writes
INBOX_SETTLE_SECONDS = 15  # an inbox file modified more recently may still be being copied in: wait for the next sync

DB_POOL_SIZE = 20       # persistent connections per process
DB_POOL_OVERFLOW = 20   # extra connections under burst; keep pool + overflow below Postgres max_connections (default 100)
