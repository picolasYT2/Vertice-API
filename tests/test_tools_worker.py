import base64
import io
import json
import os
import unittest
from unittest.mock import patch
from PIL import Image
import tools_worker as w

def image_bytes():
    out = io.BytesIO()
    Image.new("RGB", (48, 32), "white").save(out, "PNG")
    return out.getvalue()

def encoded(raw):
    return base64.b64encode(raw).decode()

class WorkerTests(unittest.TestCase):
    def test_resize_and_convert(self):
        result = w.run("/v1/tools/resize", {"base64": encoded(image_bytes()), "width": 12, "height": 8})
        im = Image.open(io.BytesIO(base64.b64decode(result["base64"])))
        self.assertEqual(im.size, (12, 8))
        result = w.run("/v1/tools/convert", {"base64": encoded(image_bytes()), "format": "jpeg"})
        self.assertEqual(Image.open(io.BytesIO(base64.b64decode(result["base64"]))).format, "JPEG")
    def test_compress_and_limits(self):
        result = w.run("/v1/tools/compress", {"base64": encoded(b"abc" * 100)})
        self.assertTrue(base64.b64decode(result["base64"]).startswith(b"PK"))
        with self.assertRaises(w.Failure):
            w.run("/v1/tools/resize", {"base64": encoded(image_bytes()), "width": 99999})
        with self.assertRaises(w.Failure):
            w.decode({"base64": "!!!"})
    def test_download_rejects_untrusted_urls(self):
        for url in ("https://instagram.com.evil.test/reel/abcde/", "http://instagram.com/reel/abcde/", "https://127.0.0.1/"):
            with self.assertRaises(w.Failure):
                w.download("reels", {"url": url, "authorized": True})
        with self.assertRaises(w.Failure):
            w.download("reels", {"url": "https://instagram.com/reel/abcde/"})
    @patch.object(w, "ytdlp", return_value={"title": "Fixture", "formats": [{"url": "https://cdn.example/file.mp4", "vcodec": "h264", "acodec": "aac", "ext": "mp4"}]})
    def test_reels_metadata(self, _):
        result = w.download("reels", {"url": "https://www.instagram.com/reel/abcde/", "authorized": True})
        self.assertEqual(result["formats"][0]["ext"], "mp4")
    @patch.object(w, "fetch_json", return_value={"results": [{"title":"Example","url":"https://example.org/image.png","license":"cc0"}]})
    def test_image_search(self, _):
        self.assertEqual(w.search("images", {"q": "test"})["items"][0]["license"], "cc0")
    def test_edge_removal(self):
        result = w.run("/v1/tools/removebg", {"base64": encoded(image_bytes()), "method":"edge-color"})
        im = Image.open(io.BytesIO(base64.b64decode(result["base64"])))
        self.assertEqual(im.getpixel((0, 0))[3], 0)
    @unittest.skipUnless(os.environ.get("VERTICE_BG_MODEL"), "model path not provided")
    def test_u2net(self):
        result = w.run("/v1/tools/removebg", {"base64": encoded(image_bytes())})
        self.assertEqual(result["method"], "u2netp")
        self.assertEqual(Image.open(io.BytesIO(base64.b64decode(result["base64"]))).mode, "RGBA")

if __name__ == "__main__":
    unittest.main()
