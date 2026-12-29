"""Bounded, stateless workers for public search, authorized downloads and file tools."""
import base64
import gzip
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
import zipfile
from html.parser import HTMLParser
from pathlib import Path
from xml.etree import ElementTree

MAX_FILE = 8 * 1024 * 1024
MAX_RESPONSE = 3 * 1024 * 1024
HOSTS = {
    "youtube": ("youtube.com", "youtu.be"), "instagram": ("instagram.com",),
    "reels": ("instagram.com",), "tiktok": ("tiktok.com",),
    "facebook": ("facebook.com", "fb.watch"), "twitter": ("x.com", "twitter.com"),
    "pinterest": ("pinterest.com", "pin.it"), "soundcloud": ("soundcloud.com",),
    "reddit": ("reddit.com", "redd.it"), "vimeo": ("vimeo.com",),
    "twitch": ("twitch.tv", "clips.twitch.tv"), "bluesky": ("bsky.app",),
    "threads": ("threads.net", "threads.com"), "tumblr": ("tumblr.com",),
    "dailymotion": ("dailymotion.com", "dai.ly"),
}
# Additional public sites supported by the installed extractors.
RESOLVE_HOSTS = tuple(h for group in HOSTS.values() for h in group) + (
    "streamable.com", "linkedin.com", "rumble.com", "bilibili.com", "b23.tv",
    "jiosaavn.com", "saavn.com", "bandcamp.com", "audiomack.com", "snapchat.com",
    "vk.com", "vk.ru", "vkvideo.ru", "flickr.com")
class Failure(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status

def text(data, key, limit=500):
    value = data.get(key)
    if not isinstance(value, str) or not value.strip() or len(value.encode()) > limit:
        raise Failure("Invalid " + key)
    return value.strip()

def fetch(url, limit=MAX_RESPONSE):
    request = urllib.request.Request(url, headers={"User-Agent": "VerticeAPI/2.0 (public metadata; https://github.com/picolasYT2/Vertice-API)"})
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            raw = response.read(limit + 1)
        if len(raw) > limit:
            raise Failure("Upstream response too large", 502)
        return raw
    except Failure:
        raise
    except Exception:
        raise Failure("Upstream unavailable or rate limited", 502) from None

def fetch_json(url):
    try:
        return json.loads(fetch(url))
    except (ValueError, UnicodeError):
        raise Failure("Invalid upstream response", 502) from None

def query(base, params):
    return base + "?" + urllib.parse.urlencode(params)

class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.items, self.active, self.meta = [], None, {}
    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a" and "result__a" in attrs.get("class", "").split():
            self.active = [attrs.get("href", ""), ""]
        if tag == "meta" and attrs.get("property") and attrs.get("content"):
            self.meta[attrs["property"]] = attrs["content"]
    def handle_data(self, value):
        if self.active:
            self.active[1] += value
    def handle_endtag(self, tag):
        if tag == "a" and self.active:
            self.items.append(self.active)
            self.active = None

def youtube_search_page(q, count):
    html = fetch(query("https://www.youtube.com/results", {"search_query": q}), 6*1024*1024).decode(errors="replace")
    match = re.search(r"ytInitialData\s*=\s*", html)
    if not match:
        return []
    try:
        data, _ = json.JSONDecoder().raw_decode(html[match.end():])
    except ValueError:
        return []
    found = []
    def visit(node):
        if len(found) >= count:
            return
        if isinstance(node, dict):
            video = node.get("videoRenderer")
            if isinstance(video, dict):
                vid = video.get("videoId", "")
                title = "".join(x.get("text", "") for x in video.get("title", {}).get("runs", []))
                if re.fullmatch(r"[A-Za-z0-9_-]{11}", vid) and title and all(x["id"] != vid for x in found):
                    found.append({"id": vid, "title": title, "url": "https://www.youtube.com/watch?v=" + vid,
                                  "duration_text": video.get("lengthText", {}).get("simpleText")})
            for value in node.values():
                visit(value)
        elif isinstance(node, list):
            for value in node:
                visit(value)
    visit(data)
    return found

def search(kind, data):
    q = text(data, "q", 200)
    try:
        count = max(1, min(20, int(data.get("limit", 10))))
    except (TypeError, ValueError):
        raise Failure("Invalid limit") from None
    items = []
    if kind == "web":
        parser = Links()
        parser.feed(fetch(query("https://html.duckduckgo.com/html/", {"q": q})).decode(errors="replace"))
        for href, title in parser.items[:count]:
            target = urllib.parse.parse_qs(urllib.parse.urlparse(href).query).get("uddg", [href])[0]
            if target.startswith(("https://", "http://")):
                items.append({"title": title.strip(), "url": target})
    elif kind == "images":
        # Openverse returns openly licensed images and requires no API key for basic access.
        result = fetch_json(query("https://api.openverse.org/v1/images/", {"q": q, "page_size": count}))
        items = [{"title": x.get("title"), "url": x.get("url"), "thumbnail": x.get("thumbnail"),
                  "source": x.get("foreign_landing_url"), "license": x.get("license"), "license_url": x.get("license_url")}
                 for x in result.get("results", [])[:count] if x.get("url")]
    elif kind == "news":
        root = ElementTree.fromstring(fetch(query("https://news.google.com/rss/search", {"q": q, "hl": "es", "gl": "AR", "ceid": "AR:es"})))
        items = [{"title": x.findtext("title"), "url": x.findtext("link"), "published": x.findtext("pubDate")} for x in root.findall(".//item")[:count]]
    elif kind == "anime":
        try:
            result = fetch_json(query("https://api.jikan.moe/v4/anime", {"q": q, "limit": count}))
            items = [{"title": x.get("title"), "url": x.get("url"), "image": x.get("images", {}).get("jpg", {}).get("image_url")} for x in result.get("data", [])[:count]]
        except Failure:
            req = urllib.request.Request("https://graphql.anilist.co", data=json.dumps({
                "query": "query($q:String,$n:Int){Page(perPage:$n){media(search:$q,type:ANIME){title{romaji english} siteUrl coverImage{medium}}}}",
                "variables": {"q": q, "n": count}}).encode(), headers={"Content-Type":"application/json", "User-Agent":"VerticeAPI/2.0"})
            try:
                with urllib.request.urlopen(req, timeout=15) as response:
                    result = json.loads(response.read(MAX_RESPONSE))
                items = [{"title": x["title"].get("english") or x["title"].get("romaji"), "url": x.get("siteUrl"), "image": x.get("coverImage", {}).get("medium")}
                         for x in result.get("data", {}).get("Page", {}).get("media", [])[:count]]
            except Exception:
                raise Failure("Anime search unavailable", 502) from None
    elif kind == "movies":
        hits = []
        for language in ("es", "en"):
            result = fetch_json(query("https://www.wikidata.org/w/api.php", {
                "action":"wbsearchentities", "search":q, "language":language, "format":"json",
                "limit":min(50, max(15, count*3))}))
            hits.extend(x["id"] for x in result.get("search", []) if x.get("id"))
            hits = list(dict.fromkeys(hits))
            if len(hits) >= count*3:
                break
        if hits:
            result = fetch_json(query("https://www.wikidata.org/w/api.php", {
                "action":"wbgetentities", "ids":"|".join(hits[:50]), "props":"claims|labels|sitelinks",
                "languages":"es|en", "sitefilter":"eswiki|enwiki", "format":"json"}))
            film_types = {"Q11424", "Q24862", "Q202866", "Q28877", "Q506240"}
            for key in hits[:50]:
                entity = result.get("entities", {}).get(key, {})
                types = {c.get("mainsnak", {}).get("datavalue", {}).get("value", {}).get("id")
                         for c in entity.get("claims", {}).get("P31", [])}
                if not types.intersection(film_types):
                    continue
                labels = entity.get("labels", {})
                title = (labels.get("es") or labels.get("en") or {}).get("value")
                links = entity.get("sitelinks", {})
                link = (links.get("eswiki") or links.get("enwiki") or {}).get("url") or "https://www.wikidata.org/wiki/" + key
                items.append({"title": title, "url": link, "id": key})
                if len(items) >= count:
                    break
    elif kind == "music":
        result = fetch_json(query("https://itunes.apple.com/search", {"term": q, "entity": "song" if kind == "music" else "movie", "limit": count}))
        items = [{"title": x.get("trackName"), "artist": x.get("artistName"), "url": x.get("trackViewUrl"), "image": x.get("artworkUrl100")} for x in result.get("results", [])[:count]]
    elif kind == "youtube":
        try:
            items = youtube_search_page(q, count)
        except Failure:
            pass
        if not items:
            try:
                result = ytdlp("ytsearch" + str(count) + ":" + q, flat=True)
                items = [{"title": x.get("title"), "url": x.get("webpage_url") or ("https://www.youtube.com/watch?v=" + str(x.get("id", ""))), "id": x.get("id"), "duration": x.get("duration")} for x in result.get("entries") or [] if x]
            except Failure:
                pass
        if not items:
            parser = Links()
            parser.feed(fetch(query("https://html.duckduckgo.com/html/", {"q": "site:youtube.com/watch " + q})).decode(errors="replace"))
            for href, title in parser.items:
                target = urllib.parse.parse_qs(urllib.parse.urlparse(href).query).get("uddg", [href])[0]
                u = urllib.parse.urlsplit(target)
                video_id = urllib.parse.parse_qs(u.query).get("v", [""])[0]
                if u.hostname in ("youtube.com", "www.youtube.com") and u.path == "/watch" and re.fullmatch(r"[A-Za-z0-9_-]{11}", video_id):
                    items.append({"title": title.strip(), "url": "https://www.youtube.com/watch?v=" + video_id, "id": video_id})
                if len(items) >= count:
                    break
    if not items:
        raise Failure("No results or upstream unavailable", 502)
    return {"items": items[:count], "source": {"web": "DuckDuckGo", "images": "Openverse", "news": "Google News", "anime": "Jikan / AniList", "music": "iTunes metadata", "movies": "Wikidata", "youtube": "YouTube / yt-dlp / DuckDuckGo"}[kind]}

def ytdlp(url, flat=False):
    exe = os.environ.get("VERTICE_YTDLP", "/opt/vertice-tools/bin/yt-dlp")
    if not os.path.isfile(exe):
        exe = "yt-dlp"
    args = [exe, "--ignore-config", "--no-plugin-dirs", "--no-cache-dir", "--no-cookies",
            "--no-cookies-from-browser", "--ies", "default,-generic", "--js-runtimes", "node", "--no-warnings", "--skip-download", "--dump-single-json", "--socket-timeout", "12",
            "--retries", "1", "--extractor-retries", "1"]
    args += ["--flat-playlist"] if flat else ["--no-playlist"]
    try:
        proc = subprocess.run(args + ["--", url], capture_output=True, timeout=25, check=False)
        if proc.returncode or len(proc.stdout) > MAX_FILE:
            raise ValueError()
        return json.loads(proc.stdout)
    except (OSError, ValueError, subprocess.TimeoutExpired):
        raise Failure("Extractor unavailable or content is not publicly accessible", 502) from None

def gallery(url):
    exe = "/opt/vertice-tools/bin/gallery-dl"
    if not os.path.isfile(exe):
        exe = "gallery-dl"
    try:
        p = subprocess.run([exe, "--config-ignore", "--dump-json", "--range", "1-40", "--", url],
                           capture_output=True, timeout=18, check=False)
        if p.returncode or len(p.stdout) > MAX_FILE:
            raise ValueError()
        entries = json.loads(p.stdout)
        formats = []
        for entry in entries:
            if isinstance(entry, list) and len(entry) >= 2 and entry[0] == 2 and isinstance(entry[1], str) and entry[1].startswith("https://"):
                formats.append({"url": entry[1]})
        return formats[:40]
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return []

def download(kind, data):
    if data.get("authorized") not in (True, "true"):
        raise Failure("Confirm authorization with authorized=true")
    url = text(data, "url", 2048)
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").lower()
    allowed = RESOLVE_HOSTS if kind == "resolve" else HOSTS[kind]
    if parsed.scheme != "https" or parsed.username or parsed.password or parsed.port not in (None, 443) or not any(host == h or host.endswith("." + h) for h in allowed):
        raise Failure("Invalid platform URL")
    if kind in ("instagram", "reels"):
        match = re.search(r"/(?:p|reels?|tv)/([A-Za-z0-9_-]{5,30})(?:/|$)", parsed.path)
        if not match:
            raise Failure("Use a public Instagram post or reel URL")
        # MIT-inspired public Open Graph extraction, canonical URL only.
        canonical = "https://www.instagram.com/p/" + match.group(1) + "/"
    try:
        info = ytdlp(url)
        formats = []
        for f in info.get("formats") or []:
            link = f.get("url") or ""
            if link.startswith("https://") and (f.get("vcodec") != "none" or f.get("acodec") != "none"):
                formats.append({k: f.get(k) for k in ("format_id", "ext", "height", "width", "vcodec", "acodec", "filesize")} | {"url": link})
        if not formats and (info.get("url") or "").startswith("https://"):
            formats = [{"url": info["url"], "ext": info.get("ext")}]
        if not formats:
            raise Failure("No public media formats found", 502)
        formats.sort(key=lambda f: (f.get("vcodec") not in (None, "none") and f.get("acodec") not in (None, "none"),
                                    f.get("height") or 0), reverse=True)
        selected = formats[:40]
        combined = next((f["url"] for f in selected if f.get("vcodec") not in (None, "none") and f.get("acodec") not in (None, "none")), None)
        return {"platform": kind, "title": info.get("title"), "duration": info.get("duration"),
                "thumbnail": info.get("thumbnail"), "video_url": combined, "formats": selected, "provider": "yt-dlp"}
    except Failure:
        formats = gallery(url)
        if formats:
            return {"platform": kind, "formats": formats, "provider": "gallery-dl"}
        if kind not in ("instagram", "reels"):
            raise Failure("No public media found by the available extractors", 502) from None
        parser = Links()
        parser.feed(fetch(canonical).decode(errors="replace"))
        video = parser.meta.get("og:video:secure_url") or parser.meta.get("og:video")
        if not video or not video.startswith("https://"):
            raise Failure("Public reel is unavailable from this server", 502) from None
        return {"platform": kind, "title": parser.meta.get("og:title"), "video_url": video, "provider": "instagram-og"}

def decode(data):
    value = data.get("base64")
    if not isinstance(value, str) or len(value) > (MAX_FILE * 4 // 3 + 8):
        raise Failure("File exceeds 8 MiB or is missing")
    try:
        raw = base64.b64decode(value, validate=True)
    except ValueError:
        raise Failure("Invalid base64") from None
    if not raw or len(raw) > MAX_FILE:
        raise Failure("Invalid file size")
    return raw

def file_result(raw, ext, method):
    if len(raw) > MAX_FILE:
        raise Failure("Output exceeds 8 MiB")
    return {"base64": base64.b64encode(raw).decode(), "extension": ext, "bytes": len(raw), "method": method}

def remove_background(im):
    import numpy as np
    import onnxruntime as ort
    from PIL import Image, ImageChops
    model = os.environ.get("VERTICE_BG_MODEL", "/opt/vertice-models/u2netp.onnx")
    try:
        options = ort.SessionOptions()
        options.intra_op_num_threads = 1
        options.inter_op_num_threads = 1
        session = ort.InferenceSession(model, sess_options=options, providers=["CPUExecutionProvider"])
        pixels = np.asarray(im.convert("RGB").resize((320, 320), Image.Resampling.LANCZOS), dtype=np.float32)
        pixels /= max(float(pixels.max()), 1e-6)
        pixels = (pixels - np.array([.485, .456, .406], dtype=np.float32)) / np.array([.229, .224, .225], dtype=np.float32)
        tensor = pixels.transpose(2, 0, 1)[None, ...]
        prediction = session.run(None, {session.get_inputs()[0].name: tensor})[0][0, 0]
        lo, hi = float(prediction.min()), float(prediction.max())
        if hi <= lo:
            raise ValueError()
        mask = Image.fromarray(np.uint8(np.clip((prediction-lo)/(hi-lo), 0, 1)*255), "L")
        mask = mask.resize(im.size, Image.Resampling.LANCZOS)
        im.putalpha(ImageChops.multiply(im.getchannel("A"), mask))
    except Exception:
        raise Failure("Background model unavailable", 503) from None

def image_tool(kind, data, raw):
    from PIL import Image, ImageChops, ImageDraw, ImageOps
    import warnings
    Image.MAX_IMAGE_PIXELS = 12_000_000
    warnings.simplefilter("error", Image.DecompressionBombWarning)
    try:
        im = ImageOps.exif_transpose(Image.open(io.BytesIO(raw))).convert("RGBA")
        im.load()
    except Exception:
        raise Failure("Invalid or oversized image") from None
    if kind == "ocr":
        lang = data.get("language", "spa+eng")
        if lang not in ("spa", "eng", "spa+eng"):
            raise Failure("Unsupported OCR language")
        buf = io.BytesIO()
        im.convert("RGB").save(buf, "PNG")
        try:
            r = subprocess.run(["tesseract", "stdin", "stdout", "-l", lang], input=buf.getvalue(), capture_output=True, timeout=30, check=True)
        except (OSError, subprocess.SubprocessError):
            raise Failure("OCR unavailable", 502) from None
        return {"text": r.stdout.decode(errors="replace")[:100000], "language": lang}
    if kind == "resize":
        try:
            w, h = int(data.get("width", im.width)), int(data.get("height", im.height))
        except (ValueError, TypeError):
            raise Failure("Invalid dimensions") from None
        if not (1 <= w <= 4096 and 1 <= h <= 4096 and w*h <= 12_000_000):
            raise Failure("Invalid dimensions")
        im = im.resize((w, h), Image.Resampling.LANCZOS)
    if kind == "removebg" and data.get("method", "u2netp") == "u2netp":
        remove_background(im)
    elif kind == "removebg" and data.get("method") == "edge-color":
        # Removes only a uniform background connected to the image border.
        bg = Image.new("RGB", im.size, im.convert("RGB").getpixel((0, 0)))
        diff = ImageChops.difference(im.convert("RGB"), bg)
        r, g, b = diff.split()
        distance = ImageChops.lighter(ImageChops.lighter(r, g), b)
        try:
            tolerance = int(data.get("tolerance", 25))
        except (ValueError, TypeError):
            raise Failure("Invalid tolerance") from None
        if not 0 <= tolerance <= 100:
            raise Failure("Invalid tolerance")
        mask = distance.point(lambda x: 255 if x > tolerance else 0)
        mask = ImageOps.expand(mask, border=1, fill=0)
        ImageDraw.floodfill(mask, (0, 0), 128)
        mask = mask.crop((1, 1, mask.width-1, mask.height-1)).point(lambda x: 0 if x == 128 else 255)
        im.putalpha(ImageChops.multiply(im.getchannel("A"), mask))
    if kind == "removebg" and data.get("method", "u2netp") not in ("u2netp", "edge-color"):
        raise Failure("Unsupported background removal method")
    fmt = str(data.get("format", "png")).lower() if kind in ("convert", "compress") else "png"
    if fmt not in ("png", "jpeg", "jpg", "webp"):
        raise Failure("Unsupported image format")
    if fmt == "jpg":
        fmt = "jpeg"
    out = io.BytesIO()
    if fmt == "jpeg":
        background = Image.new("RGB", im.size, "white")
        background.paste(im, mask=im.getchannel("A"))
        im = background
    im.save(out, fmt.upper(), **({"quality": 75 if kind == "compress" else 90} if fmt in ("jpeg", "webp") else {"optimize": True}))
    return file_result(out.getvalue(), "jpg" if fmt == "jpeg" else fmt, data.get("method", "u2netp") if kind == "removebg" else "pillow")

def media(kind, data, raw):
    allowed = ("mp3", "wav", "ogg", "flac", "mp4", "webm", "m4a")
    source = str(data.get("input_format", "mp4")).lower()
    if source not in allowed:
        raise Failure("Unsupported input format")
    outfmt = str(data.get("format", "mp3")).lower()
    if kind == "video/compress" or kind == "video/trim":
        outfmt = "mp4"
    elif kind == "video/gif":
        outfmt = "gif"
    elif outfmt not in ("mp3", "wav", "ogg", "flac", "m4a"):
        raise Failure("Unsupported audio format")
    with tempfile.TemporaryDirectory() as tmp:
        src, dst = Path(tmp)/("input."+source), Path(tmp)/("output."+outfmt)
        src.write_bytes(raw)
        cmd = ["ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-threads", "1",
               "-protocol_whitelist", "file,pipe", "-format_whitelist", "mov,mp3,wav,ogg,flac,matroska,webm",
               "-i", str(src), "-t", "60"]
        if kind == "video/trim":
            try:
                start, end = float(data.get("start", 0)), float(data.get("end", 10))
            except (ValueError, TypeError):
                raise Failure("Invalid trim range") from None
            if not 0 <= start < end <= 3600 or end-start > 60:
                raise Failure("Trim must be at most 60 seconds")
            cmd = cmd[:cmd.index("-i")] + ["-ss", str(start)] + cmd[cmd.index("-i"):]
            cmd += ["-t", str(end-start)]
        if kind.startswith("audio/"):
            cmd += ["-vn"]
            if kind == "audio/normalize":
                cmd += ["-af", "loudnorm=I=-16:TP=-1.5:LRA=11"]
        elif outfmt == "gif":
            cmd += ["-vf", "fps=10,scale=480:-1:flags=lanczos", "-t", "10"]
        else:
            cmd += ["-c:v", "libx264", "-preset", "veryfast", "-crf", "28", "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2", "-c:a", "aac"]
        cmd += ["-fs", str(MAX_FILE), str(dst)]
        try:
            subprocess.run(cmd, capture_output=True, timeout=35, check=True)
            result = dst.read_bytes()
        except (OSError, subprocess.SubprocessError):
            raise Failure("Media conversion failed or timed out", 422) from None
        return file_result(result, outfmt, "ffmpeg")

def run(path, data):
    parts = path.strip("/").split("/")
    if parts[:2] == ["v1", "search"]:
        return search(parts[2], data)
    if parts[:2] == ["v1", "download"]:
        return download(parts[2], data)
    if parts[:2] == ["v1", "tools"]:
        kind = parts[2]
        if kind == "translate":
            source = text(data, "text", 500)
            target = text(data, "target", 12)
            lang = str(data.get("source", "es"))
            if not re.fullmatch(r"[a-zA-Z-]{2,12}", target) or not re.fullmatch(r"[a-zA-Z-]{2,12}", lang):
                raise Failure("Invalid language")
            result = fetch_json(query("https://api.mymemory.translated.net/get", {"q": source, "langpair": lang + "|" + target}))
            if str(result.get("responseStatus")) != "200":
                raise Failure("Translation unavailable", 502)
            return {"text": result.get("responseData", {}).get("translatedText"), "provider": "MyMemory"}
        raw = decode(data)
        if kind in ("ocr", "resize", "removebg"):
            return image_tool(kind, data, raw)
        if kind == "convert" and data.get("input_format") == "pdf" and data.get("format") == "txt":
            try:
                r = subprocess.run(["pdftotext", "-layout", "-", "-"], input=raw, capture_output=True, timeout=20, check=True)
            except (OSError, subprocess.SubprocessError):
                raise Failure("PDF conversion failed", 422) from None
            return file_result(r.stdout, "txt", "pdftotext")
        if kind == "convert" and data.get("input_format") == "txt" and data.get("format") == "txt":
            try:
                raw.decode("utf-8")
            except UnicodeDecodeError:
                raise Failure("Expected UTF-8 text") from None
            return file_result(raw, "txt", "utf8")
        if kind == "compress" and data.get("format", "zip") in ("zip", "gzip"):
            fmt = data.get("format", "zip")
            if fmt == "gzip":
                out = gzip.compress(raw)
            else:
                buf = io.BytesIO()
                with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
                    z.writestr("file.bin", raw)
                out = buf.getvalue()
            return file_result(out, fmt, "stdlib")
        return image_tool(kind, data, raw)
    if parts[:2] == ["v1", "media"]:
        return media("/".join(parts[2:]), data, decode(data))
    raise Failure("Unknown operation")

if __name__ == "__main__":
    try:
        request = json.load(sys.stdin)
        result = run(request["path"], request["data"])
        response = {"ok": True, "result": result}
    except Failure as e:
        response = {"ok": False, "status": e.status, "error": str(e)}
    except Exception:
        response = {"ok": False, "status": 502, "error": "Worker operation failed"}
    json.dump(response, sys.stdout, ensure_ascii=True)
