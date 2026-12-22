"""TorBox WebDL API client, link-gate resolver, archive extraction, and janitor."""

import http.cookiejar
import json
import os
import re
import shutil
import subprocess
import time
import urllib.parse
import urllib.request

from webdl_bridge.http_utils import (
    ext_of,
    fmt_size,
    host_of,
    http_get,
    http_get_noredirect,
    http_post_form,
    http_post_json,
    log,
)


class TorBoxClient:
    """Handles TorBox WebDL API, link-gate countdowns, archive extraction, and cleanup."""

    def __init__(
        self,
        settings,
        state,
        direct,
        *,
        http_get_fn=http_get,
        http_post_form_fn=http_post_form,
        http_post_json_fn=http_post_json,
        http_get_noredirect_fn=http_get_noredirect,
        log_fn=log,
        rate_limit_cooldown=60,
    ):
        self.settings = settings
        self.state = state
        self.direct = direct
        self.http_get = http_get_fn
        self.http_post_form = http_post_form_fn
        self.http_post_json = http_post_json_fn
        self.http_get_noredirect = http_get_noredirect_fn
        self.log = log_fn
        self.rate_limit_cooldown = rate_limit_cooldown
        self._rate_limit_until = 0.0

    def supported_host(self, url):
        """Only emit hosters TorBox can actually resolve (allowlist, 6h cache)."""
        if self.direct.input_host(url) is not None:
            return True
        if time.time() - self.state.hosters["ts"] > 21600 or not self.state.hosters["domains"]:
            try:
                data = json.loads(
                    self.http_get(
                        "https://api.torbox.app/v1/api/webdl/hosters",
                        timeout=15,
                        headers={"Authorization": f"Bearer {self.settings.torbox_api}"},
                    )
                )
                domains = set()
                for h in data.get("data") or []:
                    if h.get("status"):
                        for d in h.get("domains") or []:
                            domains.add(d.lower().lstrip("www."))
                self.state.hosters["domains"] = domains
                self.state.hosters["ts"] = time.time()
                self.log(f"hosters allowlist: {len(domains)} domains")
            except Exception as e:
                self.log(f"hosters fetch failed: {e}")
                if not self.state.hosters["domains"]:
                    return True
        host = host_of(url)
        return any(host == d or host.endswith("." + d) for d in self.state.hosters["domains"])

    def is_resolver(self, url):
        host = host_of(url)
        return any(host == d or host.endswith("." + d) for d in self.settings.resolver_hosts)

    def resolve_gate(self, url):
        """Emulate a link-gate countdown (/go/<id>) -> real destination URL."""
        cj = http.cookiejar.CookieJar()
        op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))

        def greq(u, data=None, headers=None):
            r = urllib.request.Request(
                u, data=data, headers={"User-Agent": self.settings.ua, **(headers or {})}
            )
            return op.open(r, timeout=30)

        html = greq(url).read().decode("utf8", "replace")
        tok = re.search(r'session_token":"([0-9A-Za-z]{64})"', html)
        csrf = re.search(r'csrf-token" content="([^"]+)"', html)
        act = re.search(r'endpoint = "([^"]+activity)"', html)
        comp = re.search(r'completeUrl="([^"]+)"', html)
        if not (tok and csrf and act and comp):
            raise RuntimeError("gate page format not recognized")
        tok, csrf = tok.group(1), csrf.group(1)
        act = act.group(1).replace("\\/", "/")
        comp = comp.group(1).replace("\\/", "/")
        headers = {
            "Content-Type": "application/json",
            "X-CSRF-TOKEN": csrf,
            "X-Requested-With": "XMLHttpRequest",
        }
        deadline = time.time() + self.settings.gate_timeout
        while time.time() < deadline:
            body = json.dumps(
                {"session_token": tok, "event": "heartbeat", "active_delta": 4}
            ).encode()
            res = json.loads(greq(act, data=body, headers=headers).read())
            if res.get("can_complete"):
                out = json.loads(
                    greq(
                        comp,
                        data=json.dumps({"session_token": tok}).encode(),
                        headers=headers,
                    ).read()
                )
                dest = (out or {}).get("destination_url")
                if dest and dest.startswith("http"):
                    self.log(f"gate resolved -> {dest[:80]}")
                    return dest
                raise RuntimeError(f"gate complete returned no URL: {out}")
            time.sleep(min(4, max(1, int(res.get("remaining_seconds") or 4))))
        raise TimeoutError(f"gate timed out for {url[:80]}")

    def create_webdl(self, link):
        code, body = self.http_post_form(
            "https://api.torbox.app/v1/api/webdl/createwebdownload",
            {"link": link},
            headers={"Authorization": f"Bearer {self.settings.torbox_api}"},
        )
        try:
            data = json.loads(body)
        except Exception:
            data = {"success": False, "detail": body.decode("utf8", "replace")[:200]}
        if code >= 400 or not data.get("success"):
            raise RuntimeError(f"HTTP {code}: {body.decode('utf8', 'replace')[:200]}")
        return data

    def torbox_mylist(self, web_id=None):
        qs = f"?id={web_id}" if web_id else ""
        data = json.loads(
            self.http_get(
                f"https://api.torbox.app/v1/api/webdl/mylist{qs}",
                timeout=20,
                headers={"Authorization": f"Bearer {self.settings.torbox_api}"},
            )
        )
        d = data.get("data")
        if isinstance(d, list):
            return d[0] if d else None
        return d

    @staticmethod
    def webdl_ready(item):
        if item.get("download_finished") or item.get("download_present"):
            return True
        state = str(item.get("download_state") or item.get("status") or "").lower()
        return any(s in state for s in ("completed", "cached", "seeding", "uploaded", "downloaded"))

    def classify_files(self, item):
        files = item.get("files") or []
        playable, archives = [], []
        for f in files:
            e = ext_of(str(f.get("name") or f.get("short_name") or ""))
            if e in self.settings.playable:
                playable.append(f)
            elif e in self.settings.archive:
                archives.append(f)
        best = lambda lst: max(lst, key=lambda f: f.get("size") or 0) if lst else None
        return best(playable), best(archives)

    def requestdl_url(self, web_id, file_id=None, zip_link=False):
        return (
            "https://api.torbox.app/v1/api/webdl/requestdl"
            f"?token={urllib.parse.quote(self.settings.torbox_api)}&web_id={web_id}"
            + (f"&file_id={file_id}" if file_id is not None else "")
            + ("&zip_link=true" if zip_link else "")
            + "&redirect=true"
        )

    def extract_dir(self, web_id):
        return os.path.join(self.settings.data_dir, "extracted", str(web_id))

    def list_extracted_videos(self, out_dir):
        videos = []
        if not os.path.isdir(out_dir):
            return videos
        for root, _, fns in os.walk(out_dir):
            for fn in fns:
                if ext_of(fn) in self.settings.playable:
                    videos.append(os.path.relpath(os.path.join(root, fn), out_dir))
        videos.sort(key=lambda r: os.path.getsize(os.path.join(out_dir, r)), reverse=True)
        return videos

    def cleanup_scratch(self):
        """Remove stale wdl-* staging dirs on SSD left behind by crashes/restarts."""
        if not self.settings.scratch_dir or not os.path.isdir(self.settings.scratch_dir):
            return
        for name in os.listdir(self.settings.scratch_dir):
            if name.startswith("wdl-"):
                p = os.path.join(self.settings.scratch_dir, name)
                try:
                    shutil.rmtree(p, ignore_errors=True)
                    self.log(f"scratch cleanup: removed stale {name}")
                except Exception:
                    pass

    def can_stage_on_scratch(self, expected_size):
        """Use SSD scratch only when archive fits comfortably and SSD has enough free space."""
        if not self.settings.scratch_dir or not os.path.isdir(self.settings.scratch_dir):
            return False
        if expected_size and expected_size > self.settings.scratch_max_bytes:
            return False
        try:
            free = shutil.disk_usage(self.settings.scratch_dir).free
        except Exception:
            return False
        need = max(
            self.settings.scratch_min_free_bytes,
            (expected_size or self.settings.scratch_max_bytes) * 2,
        )
        return free >= need

    def stage_extracted_videos(self, src_dir, dst_dir):
        """Copy extracted videos sequentially (16 MiB buffer) from SSD scratch to HDD."""
        videos = self.list_extracted_videos(src_dir)
        os.makedirs(dst_dir, exist_ok=True)
        for rel in videos:
            src = os.path.join(src_dir, rel)
            dst = os.path.join(dst_dir, rel)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            tmp = dst + ".part"
            with open(src, "rb") as rf, open(tmp, "wb") as wf:
                shutil.copyfileobj(rf, wf, 16 * 1024 * 1024)
            os.replace(tmp, dst)
        return videos

    def download_and_extract(
        self, web_id, file_id, file_name=None, expected_size=0, progress_cb=None
    ):
        """Download the archive from TorBox CDN and extract the largest video."""
        out_dir = self.extract_dir(web_id)
        os.makedirs(out_dir, exist_ok=True)
        existing = self.list_extracted_videos(out_dir)
        if existing:
            self.log(f"extraction fast-path: {len(existing)} video(s) already extracted in {out_dir}")
            return existing

        cdn = self.requestdl_url(web_id, file_id=file_id)
        real = self.http_get_noredirect(cdn, timeout=20) or cdn
        stage_root = None
        dl_dir = out_dir
        extract_target = out_dir
        aria_conns = ("1", "--disk-cache=128M")
        if self.can_stage_on_scratch(expected_size):
            stage_root = os.path.join(
                self.settings.scratch_dir,
                f"wdl-{web_id}-{os.getpid()}-{int(time.time() * 1000)}",
            )
            extract_target = os.path.join(stage_root, "out")
            os.makedirs(extract_target, exist_ok=True)
            dl_dir = stage_root
            aria_conns = ("4", "--disk-cache=64M")
        archive_path = os.path.join(
            dl_dir,
            f"src-{os.getpid()}-{int(time.time() * 1000)}"
            + (ext_of(file_name or "") or ".rar"),
        )
        self.log(
            f"downloading archive web_id={web_id} "
            f"mode={'ssd-scratch' if stage_root else 'hdd-seq'} "
            f"file={file_name or os.path.basename(archive_path)}"
        )
        if progress_cb:
            progress_cb("Descargando...", 0)
        t_dl = time.time()
        try:
            aria2 = shutil.which("aria2c")
            if aria2:
                proc = subprocess.Popen(
                    [
                        aria2,
                        "-x", aria_conns[0],
                        "-s", aria_conns[0],
                        "-k", "1M",
                        aria_conns[1],
                        "--file-allocation=none",
                        "--allow-overwrite=true",
                        "--auto-file-renaming=false",
                        "--quiet=true",
                        "--connect-timeout=15",
                        "--timeout=30",
                        "--max-tries=3",
                        "--retry-wait=2",
                        "-U", self.settings.ua,
                        "-d", dl_dir,
                        "-o", os.path.basename(archive_path),
                        real,
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                dl_deadline = t_dl + 900
                while proc.poll() is None:
                    if time.time() > dl_deadline:
                        proc.kill()
                        raise subprocess.TimeoutExpired("aria2c", 900)
                    if progress_cb and expected_size > 0 and os.path.exists(archive_path):
                        try:
                            pct = int(os.path.getsize(archive_path) * 100 / expected_size)
                            progress_cb("Descargando...", min(99, pct))
                        except Exception:
                            pass
                    time.sleep(0.5)
                out_s, err_s = proc.communicate()
                if proc.returncode != 0:
                    err_tail = (err_s or out_s or "").strip()[-200:]
                    self.log(f"aria2c failed web_id={web_id} rc={proc.returncode}: {err_tail}")
                    raise subprocess.CalledProcessError(proc.returncode, "aria2c", out_s, err_s)
            else:
                req = urllib.request.Request(real, headers={"User-Agent": self.settings.ua})
                with urllib.request.urlopen(req, timeout=600) as r, open(archive_path, "wb") as w:
                    shutil.copyfileobj(r, w, 1024 * 1024)
            dl_s = max(time.time() - t_dl, 0.01)
            dl_sz = os.path.getsize(archive_path) if os.path.exists(archive_path) else 0
            mbps = (dl_sz / (1024 * 1024)) / dl_s
            self.log(
                f"downloaded archive web_id={web_id} "
                f"size={fmt_size(dl_sz) or f'{dl_sz}B'} in {dl_s:.1f}s ({mbps:.1f} MB/s)"
            )

            t_ex = time.time()
            if progress_cb:
                progress_cb("Procesando video...", None)
            self.log(
                f"extracting web_id={web_id} archive={os.path.basename(archive_path)} -> {extract_target}"
            )
            try:
                subprocess.run(
                    ["bsdtar", "-xf", archive_path, "-C", extract_target],
                    check=True,
                    timeout=600,
                )
            except subprocess.CalledProcessError as e:
                self.log(
                    f"bsdtar failed web_id={web_id} rc={e.returncode}; "
                    f"trying {len(self.settings.archive_passwords)} password(s)"
                )
                sevenzip = shutil.which("7zz") or shutil.which("7z")
                is_7z = archive_path.lower().endswith(".7z")
                for idx, pw in enumerate(self.settings.archive_passwords, 1):
                    if is_7z and sevenzip:
                        cmd = [sevenzip, "x", "-y", f"-p{pw}", f"-o{extract_target}", archive_path]
                    elif is_7z:
                        cmd = [
                            "bsdtar", "-xf", archive_path, "-C", extract_target,
                            f"--passphrase={pw}",
                        ]
                    else:
                        cmd = ["unrar", "x", "-o+", f"-p{pw}", archive_path, extract_target + "/"]
                    r = subprocess.run(cmd, timeout=600, capture_output=True)
                    if r.returncode == 0:
                        self.log(f"archive extracted web_id={web_id} with password #{idx}")
                        break
                    if r.returncode in (1, 2, 3) and self.list_extracted_videos(extract_target):
                        self.log(
                            f"archive extractor exited {r.returncode} (multi-part volume) "
                            f"web_id={web_id}, found extracted playable videos"
                        )
                        break
                else:
                    self.log(f"extraction failed web_id={web_id}: no working password")
                    raise RuntimeError("extraction failed (encrypted archive, no working password)")
            for p in (archive_path, archive_path + ".aria2"):
                if os.path.exists(p):
                    try:
                        os.remove(p)
                    except Exception:
                        pass
            if stage_root is not None:
                if progress_cb:
                    progress_cb("Guardando video...", None)
                t_mv = time.time()
                videos = self.stage_extracted_videos(extract_target, out_dir)
                self.log(
                    f"staged web_id={web_id} from scratch to data in {time.time() - t_mv:.1f}s: "
                    f"{len(videos)} video(s) {videos[:5]}"
                )
            else:
                videos = self.list_extracted_videos(out_dir)
            self.log(
                f"extracted web_id={web_id} in {time.time() - t_ex:.1f}s: "
                f"{len(videos)} video(s) {videos[:5]}"
            )
            return videos
        finally:
            for p in (archive_path, archive_path + ".aria2"):
                if os.path.exists(p):
                    try:
                        os.remove(p)
                    except Exception:
                        pass
            if stage_root and os.path.exists(stage_root):
                shutil.rmtree(stage_root, ignore_errors=True)

    @staticmethod
    def is_stalled_active(item):
        if not item or not item.get("active") or item.get("download_finished"):
            return False
        state = str(item.get("download_state") or item.get("status") or "").lower()
        return any(k in state for k in ("stalled", "checking", "queued", "failed", "error"))

    def delete_webdl(self, web_id):
        """Best-effort deletion of a TorBox webdl slot."""
        if web_id is None:
            return False
        auth = {"Authorization": f"Bearer {self.settings.torbox_api}"}
        try:
            code, _ = self.http_post_json(
                "https://api.torbox.app/v1/api/webdl/controlwebdownload",
                {"webdl_id": web_id, "operation": "delete"},
                timeout=15,
                headers=auth,
            )
            return 200 <= int(code) < 300
        except Exception as ex:
            self.log(f"delete_webdl {web_id} failed: {ex}")
            return False

    def evict_stalled_downloads(self, max_evict=1):
        """Inspect active webdls/torrents and delete up to max_evict stalled slots."""
        auth = {"Authorization": f"Bearer {self.settings.torbox_api}"}
        targets = (
            (
                "webdl",
                "https://api.torbox.app/v1/api/webdl/mylist",
                "https://api.torbox.app/v1/api/webdl/controlwebdownload",
                "webdl_id",
            ),
            (
                "torrent",
                "https://api.torbox.app/v1/api/torrents/mylist",
                "https://api.torbox.app/v1/api/torrents/controltorrent",
                "torrent_id",
            ),
        )
        evicted = 0
        for kind, list_url, ctrl_url, id_field in targets:
            if evicted >= max_evict:
                break
            try:
                data = json.loads(self.http_get(list_url, timeout=15, headers=auth))
                items = data.get("data") or []
                if not isinstance(items, list):
                    continue
                for it in items:
                    if evicted >= max_evict:
                        break
                    if not self.is_stalled_active(it):
                        continue
                    wid = it.get("id")
                    if wid is None:
                        continue
                    code, _ = self.http_post_json(
                        ctrl_url,
                        {id_field: wid, "operation": "delete"},
                        timeout=15,
                        headers=auth,
                    )
                    if code < 400:
                        evicted += 1
                        self.log(
                            f"torbox evicted stalled {kind} id={wid} "
                            f"state={it.get('download_state')}"
                        )
            except Exception as e:
                self.log(f"torbox evict_stalled ({kind}) failed: {e}")
        return evicted

    def ensure_webdl(
        self,
        link,
        progress_cb=None,
        max_retries=2,
        retry_delays=(5, 10),
        sleep_fn=time.sleep,
    ):
        """Return (item, web_id); creates the webdl on TorBox if needed."""
        with self.state.lock:
            web_id = (self.state.links.get(link) or {}).get("web_id")
        if web_id:
            try:
                item = self.torbox_mylist(web_id)
                if item:
                    return item, web_id
            except Exception:
                pass
        if time.time() < self._rate_limit_until:
            raise RuntimeError("HTTP 429: RATE_LIMIT_EXCEEDED (cooldown active)")
        res = None
        for attempt in range(max_retries + 1):
            self.log(f"creating webdl for {link[:80]}")
            try:
                res = self.create_webdl(link)
                break
            except RuntimeError as e:
                msg = str(e)
                if "HTTP 429" in msg and "RATE_LIMIT_EXCEEDED" in msg:
                    self._rate_limit_until = time.time() + self.rate_limit_cooldown
                    self.log(
                        f"torbox RATE_LIMIT_EXCEEDED, entering cooldown for "
                        f"{self.rate_limit_cooldown}s"
                    )
                    raise
                if "HTTP 429" in msg and "ACTIVE_LIMIT" in msg and attempt < max_retries:
                    evicted = self.evict_stalled_downloads(max_evict=1)
                    delay = 1 if evicted > 0 else retry_delays[min(attempt, len(retry_delays) - 1)]
                    self.log(
                        f"torbox ACTIVE_LIMIT for {link[:80]}, evicted={evicted}, retrying in {delay}s "
                        f"({attempt + 1}/{max_retries})"
                    )
                    if progress_cb:
                        progress_cb("Servidor ocupado, reintentando...", None)
                    sleep_fn(delay)
                    continue
                raise
        web_id = (res.get("data") or {}).get("webdownload_id")
        if not web_id:
            raise RuntimeError(res.get("detail") or res.get("error") or "rejected")
        self.log(f"created webdl id={web_id} for {link[:80]}")
        with self.state.lock:
            self.state.links[link] = {"web_id": web_id}
            self.state.save_links()
        return None, web_id

    def janitor(self):
        base = os.path.join(self.settings.data_dir, "extracted")
        while True:
            time.sleep(3600)
            if not os.path.isdir(base):
                continue
            now = time.time()
            removed = []
            for wid in os.listdir(base):
                d = os.path.join(base, wid)
                if not os.path.isdir(d):
                    continue
                if now - os.path.getmtime(d) > self.settings.extract_ttl:
                    shutil.rmtree(d, ignore_errors=True)
                    removed.append(wid)
            if removed:
                with self.state.lock:
                    for k, v in list(self.state.links.items()):
                        if str(v.get("web_id")) in removed:
                            v.pop("file", None)
                            v.pop("files", None)
                    self.state.save_links()
                self.log(f"janitor pruned {len(removed)} expired extracted dirs")
