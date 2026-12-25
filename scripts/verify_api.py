#!/usr/bin/env python3
"""Verify a running dsv41-flash endpoint: health, auth, chat, multimodal, metrics.

Environment:
  DSV41_BASE_URL     required, e.g. http://192.0.2.1:8888
  DSV41_API_KEY      optional; sent as Authorization: Bearer
  DSV41_MODEL        default DeepSeek-V4.1-Flash-1017
  DSV41_ALLOW_PRIVATE  set to 1 to allow a loopback/private/LAN address
                       (the default refuses those, like an SSRF guard)

Exit code 0 only when every check passes. One JSON object per line.
"""
import base64
import ipaddress
import json
import os
import struct
import sys
import urllib.error
import urllib.parse
import urllib.request
import zlib

MODEL = os.environ.get("DSV41_MODEL", "DeepSeek-V4.1-Flash-1017")
API_KEY = os.environ.get("DSV41_API_KEY", "").strip()
BASE = os.environ.get("DSV41_BASE_URL", "").strip().rstrip("/")
ALLOW_PRIVATE = os.environ.get("DSV41_ALLOW_PRIVATE") == "1"

if not BASE:
    sys.exit("set DSV41_BASE_URL, e.g. http://192.0.2.1:8888")

_u = urllib.parse.urlsplit(BASE)
if _u.scheme not in ("http", "https") or not _u.hostname:
    sys.exit("DSV41_BASE_URL must be http(s)://host[:port]")
_host = _u.hostname.lower()
if not ALLOW_PRIVATE:
    try:
        ip = ipaddress.ip_address(_host)
    except ValueError:
        ip = None
    if _host == "localhost" or (ip is not None and (
            ip.is_private or ip.is_loopback or ip.is_reserved or ip.is_link_local)):
        sys.exit("refusing a private/loopback host; set DSV41_ALLOW_PRIVATE=1 for a LAN test")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redirect blocked", headers, fp)


_OPENER = urllib.request.build_opener(_NoRedirect)


def _url(path):
    if (not path.startswith("/") or ".." in path or "//" in path
            or any(c in path for c in "\\@?#")):
        raise ValueError("rejected path: %r" % path)
    return BASE + path


def _open(path, payload=None, timeout=300, accept="application/json"):
    headers = {"Accept": accept}
    if API_KEY:
        headers["Authorization"] = "Bearer " + API_KEY
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode()
    req = urllib.request.Request(_url(path), data=data, headers=headers,
                                 method="POST" if data is not None else "GET")
    return _OPENER.open(req, timeout=timeout)


def _json(path, payload=None, timeout=300):
    with _open(path, payload, timeout) as r:
        return r.status, json.loads(r.read())


def _code(path, timeout=30):
    try:
        with _open(path, None, timeout) as r:
            r.read(64)
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def report(name, ok, **kw):
    rec = {"test": name, "ok": bool(ok)}
    rec.update(kw)
    print(json.dumps(rec, ensure_ascii=False), flush=True)
    return ok


def png_solid(w, h, rgb):
    raw = b"".join(b"\x00" + bytes(rgb) * w for _ in range(h))

    def chunk(tag, data):
        return (struct.pack(">I", len(data)) + tag + data
                + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF))

    return (b"\x89PNG\r\n\x1a\n"
            + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw))
            + chunk(b"IEND", b""))


def main():
    ok = True

    # 1. /health is always open
    try:
        st, body = _json("/health", timeout=20)
        ok &= report("health", st == 200 and isinstance(body, dict),
                     status=st, model=body.get("model") if isinstance(body, dict) else None)
    except Exception as e:
        ok &= report("health", False, error=str(e))

    # 2. auth boundary
    st = _code("/v1/models")
    expected = 401 if API_KEY else 200
    ok &= report("models_without_key", st == expected, status=st, expected=expected)

    if API_KEY:
        try:
            st, body = _json("/v1/models", timeout=30)
            ids = [m.get("id") for m in body.get("data", [])]
            ok &= report("models_with_key", st == 200 and MODEL in ids,
                         status=st, models=ids)
        except Exception as e:
            ok &= report("models_with_key", False, error=str(e))

    # 3. deterministic short answer
    try:
        st, body = _json("/v1/chat/completions", {
            "model": MODEL,
            "messages": [{"role": "user", "content": "17*23? Answer with the number only."}],
            "max_tokens": 32,
            "temperature": 0,
            "chat_template_kwargs": {"thinking": False},
        }, timeout=120)
        text = (body["choices"][0]["message"].get("content") or "").strip()
        ok &= report("chat_391", st == 200 and "391" in text, status=st, text=text[:80])
    except Exception as e:
        ok &= report("chat_391", False, error=str(e))

    # 4. multimodal through a data URL
    try:
        b64 = base64.b64encode(png_solid(64, 64, (255, 0, 0))).decode()
        st, body = _json("/v1/chat/completions", {
            "model": MODEL,
            "max_tokens": 32,
            "chat_template_kwargs": {"thinking": False},
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "What color is this image? One word."},
                {"type": "image_url",
                 "image_url": {"url": "data:image/png;base64," + b64}},
            ]}],
        }, timeout=120)
        text = (body["choices"][0]["message"].get("content") or "").strip().lower()
        ok &= report("multimodal_red", st == 200 and "red" in text, status=st, text=text[:80])
    except Exception as e:
        ok &= report("multimodal_red", False, error=str(e))

    # 5. metrics (with --metrics-open this needs no key)
    try:
        with _open("/metrics", None, 30, "*/*") as r:
            text = r.read().decode("utf-8", "replace")
        ok &= report("metrics", r.status == 200 and "tensorfold:" in text,
                     status=r.status, bytes=len(text))
    except Exception as e:
        ok &= report("metrics", False, error=str(e))

    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
