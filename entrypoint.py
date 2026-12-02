#!/app/.venv/bin/python
"""
Python entrypoint to avoid relying on /bin/sh in hardened runtime images.
Performs simple checks and execs the provided command.
"""
import os
import sys
import tempfile


def writable(path):
  """Whether files can be created in `path` (which is created when missing)."""
  try:
    os.makedirs(path, exist_ok=True)
    probe = os.path.join(path, ".llm_mount_test")
    with open(probe, "w") as f:
      f.write("")
    os.remove(probe)
    return True
  except OSError:
    return False


def choose_data_dir():
  """The scratch directory for the search index and a generated certificate.

  Nothing in it has to survive a restart, so a missing or read-only /data is not an error: a temporary directory
  takes its place (the index is rebuilt and the self-signed certificate regenerated at every start).
  """
  wanted = os.environ.get("DATA_DIR") or "/data"
  if writable(wanted):
    return wanted
  fallback = os.path.join(tempfile.gettempdir(), "llm-meme-data")
  if not writable(fallback):
    print(f"[startup] ERROR: neither {wanted} nor {fallback} is writable. Aborting.")
    sys.exit(1)
  print(f"[startup] {wanted} is not writable: using {fallback}. The search index and the self-signed "
        "certificate are rebuilt on every start; mount a writable volume at /data to keep the certificate.")
  os.environ["DATA_DIR"] = fallback
  return fallback


def configured_path(name):
  """SSL_CERT_FILE / SSL_KEY_FILE as set by the operator (distribution CA-bundle defaults do not count)."""
  from llm_memedescriber.constants import SYSTEM_DEFAULT_SSL_PATHS
  value = os.environ.get(name)
  return value if value and value not in SYSTEM_DEFAULT_SSL_PATHS else None


def ensure_ssl_certificates():
  """The certificate and key to serve with: the operator's own, else a generated self-signed pair.

  Returns (cert_path, key_path), or None when they cannot be had.
  """
  try:
    from llm_memedescriber.ssl_helpers import validate_certificate_files
    cert_path, key_path = validate_certificate_files(configured_path("SSL_CERT_FILE"), configured_path("SSL_KEY_FILE"))
    print(f"[startup] SSL certificates ready: {cert_path}")
    return cert_path, key_path
  except Exception as exc:
    print(f"[startup] ERROR: Failed to initialize SSL certificates: {exc}", file=sys.stderr)
    return None


def with_tls_flags(cmd, cert_path, key_path):
  """`cmd` with uvicorn's certificate flags added, unless it already carries its own."""
  if "uvicorn" not in " ".join(cmd) or any(arg.startswith("--ssl-certfile") for arg in cmd):
    return cmd
  return cmd + [f"--ssl-certfile={cert_path}", f"--ssl-keyfile={key_path}"]


def main():
  venv_bin = "/app/.venv/bin"
  if os.path.isdir(venv_bin):
    os.environ["PATH"] = venv_bin + ":" + os.environ.get("PATH", "")
    print(f"[startup] Activated venv at {venv_bin}")

  try:
    uid = os.getuid()
  except Exception as e:
    print(f"[startup] Warning: Failed to get uid: {e}")
    uid = "?"
  try:
    gid = os.getgid()
  except Exception as e:
    print(f"[startup] Warning: Failed to get gid: {e}")
    gid = "?"

  print(f"[startup] Running as: uid={uid} gid={gid}")

  choose_data_dir()  # before anything imports the package: its paths are read from DATA_DIR at import

  # Ensure SSL certificates exist before starting uvicorn
  certificates = ensure_ssl_certificates()
  if certificates is None:
    sys.exit(1)

  if len(sys.argv) <= 1:
    print("[startup] ERROR: No command provided. entrypoint requires CMD to be set in Dockerfile.")
    sys.exit(1)

  cmd = with_tls_flags(sys.argv[1:], *certificates)
  print("[startup] Launching: ", " ".join(cmd))

  # Replace current process with the requested command
  os.execvp(cmd[0], cmd)


if __name__ == "__main__":
  main()
