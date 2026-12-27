"""Fetch the pinned U²-Net small model at image build time."""
import hashlib
import pathlib
import urllib.request
url = "https://github.com/danielgatis/rembg/releases/download/v0.0.0/u2netp.onnx"
expected = "309c8469258dda742793dce0ebea8e6dd393174f89934733ecc8b14c76f4ddd8"
with urllib.request.urlopen(url, timeout=180) as response:
    model = response.read(6 * 1024 * 1024)
if hashlib.sha256(model).hexdigest() != expected:
    raise SystemExit("Model checksum mismatch")
dest = pathlib.Path("/opt/vertice-models/u2netp.onnx")
dest.parent.mkdir(parents=True, exist_ok=True)
dest.write_bytes(model)
