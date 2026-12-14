import hashlib
import json
import os
import re
import sqlite3
import subprocess
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

DB_PATH = os.getenv("DB_PATH", "/data/media.sqlite3")
ROOTS = [Path(p).resolve() for p in os.getenv("MEDIA_ROOTS", "/media").split(":") if p.strip()]
AUDIO_EXT = {".mp3", ".flac", ".wav", ".aiff", ".aif", ".m4a", ".aac", ".ogg", ".opus", ".wma", ".ape", ".wv", ".dsf", ".dff"}
VIDEO_EXT = {".mp4", ".mkv", ".avi", ".mov", ".wmv", ".m4v", ".mpg", ".mpeg", ".ts", ".webm", ".iso"}
IMAGE_EXT = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".tif", ".tiff", ".heic", ".heif", ".avif"}
# Directories excluded from media indexing.
# Additional directory names can be configured through EXTRA_EXCLUDED_DIRS.
EXCLUDED_DIR_NAMES = {
    ".@__thumb",       # QNAP thumbnails
    "@Recycle",        # QNAP recycle bin
    "@eaDir",          # Synology thumbnails
    ".snapshot",       # Filesystem snapshots
    "#recycle",
    "$RECYCLE.BIN",
    "System Volume Information",
    "lost+found",
}

EXCLUDED_DIR_NAMES.update(
    name.strip().lower()
    for name in os.getenv("EXTRA_EXCLUDED_DIRS", "").split(",")
    if name.strip()
)

EXCLUDED_DIR_NAMES = {name.lower() for name in EXCLUDED_DIR_NAMES}

app = FastAPI(title="Media Manager", version="0.1.0")
scan_lock = threading.Lock()
hash_lock = threading.Lock()
metadata_lock = threading.Lock()
metadata_resume_event = threading.Event()
metadata_resume_event.set()
cue_lock = threading.Lock()


@contextmanager
def db():
    """Open a short-lived SQLite connection and always close it."""
    parent = os.path.dirname(DB_PATH)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA foreign_keys=ON")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript("""
        CREATE TABLE IF NOT EXISTS scan_sources (
          id TEXT PRIMARY KEY, name TEXT NOT NULL, path TEXT NOT NULL UNIQUE,
          media_type TEXT NOT NULL DEFAULT 'auto', enabled INTEGER NOT NULL DEFAULT 1, removed INTEGER NOT NULL DEFAULT 0,
          last_scan_at TEXT, last_status TEXT NOT NULL DEFAULT 'never',
          file_count INTEGER NOT NULL DEFAULT 0, total_bytes INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS scan_runs (
          id TEXT PRIMARY KEY, source_id TEXT NOT NULL, started_at TEXT NOT NULL,
          finished_at TEXT, status TEXT NOT NULL, files_seen INTEGER NOT NULL DEFAULT 0,
          errors INTEGER NOT NULL DEFAULT 0, message TEXT,
          FOREIGN KEY(source_id) REFERENCES scan_sources(id)
        );
        CREATE TABLE IF NOT EXISTS media_files (
          id INTEGER PRIMARY KEY AUTOINCREMENT, source_id TEXT NOT NULL,
          path TEXT NOT NULL UNIQUE, relative_path TEXT NOT NULL, filename TEXT NOT NULL,
          extension TEXT NOT NULL, media_type TEXT NOT NULL, size_bytes INTEGER NOT NULL,
          mtime REAL NOT NULL, duration REAL, codec TEXT, sample_rate INTEGER,
          channels INTEGER, width INTEGER, height INTEGER, bitrate INTEGER,
          sha256 TEXT, status TEXT NOT NULL DEFAULT 'online', first_seen_at TEXT NOT NULL,
          last_seen_at TEXT NOT NULL, last_scanned_at TEXT NOT NULL,
          FOREIGN KEY(source_id) REFERENCES scan_sources(id)
        );
        CREATE INDEX IF NOT EXISTS idx_media_source ON media_files(source_id);
        CREATE INDEX IF NOT EXISTS idx_media_type ON media_files(media_type);
        CREATE INDEX IF NOT EXISTS idx_media_sha ON media_files(sha256);
        CREATE INDEX IF NOT EXISTS idx_media_filename ON media_files(filename);
        CREATE TABLE IF NOT EXISTS music_metadata (
          file_id INTEGER PRIMARY KEY,
          title TEXT, artist TEXT, album TEXT, album_artist TEXT,
          date TEXT, genre TEXT, track_number TEXT, disc_number TEXT,
          composer TEXT, comment TEXT, raw_json TEXT NOT NULL DEFAULT '{}',
          extracted_at TEXT NOT NULL,
          FOREIGN KEY(file_id) REFERENCES media_files(id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS metadata_jobs (
          id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT,
          status TEXT NOT NULL, total INTEGER NOT NULL DEFAULT 0,
          processed INTEGER NOT NULL DEFAULT 0, extracted INTEGER NOT NULL DEFAULT 0,
          missing_basic INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0,
          current_path TEXT, message TEXT
        );
        CREATE TABLE IF NOT EXISTS metadata_failures (
          file_id INTEGER PRIMARY KEY,
          error_type TEXT NOT NULL,
          error_message TEXT NOT NULL,
          failed_at TEXT NOT NULL,
          attempts INTEGER NOT NULL DEFAULT 1,
          FOREIGN KEY(file_id) REFERENCES media_files(id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_metadata_failures_failed_at
          ON metadata_failures(failed_at);
        CREATE INDEX IF NOT EXISTS idx_music_artist ON music_metadata(artist);
        CREATE INDEX IF NOT EXISTS idx_music_album ON music_metadata(album);

        -- CUE parsing is a separate, read-only logical layer. The source CUE
        -- file remains indexed in media_files and is never modified.
        CREATE TABLE IF NOT EXISTS cue_sheets (
          cue_file_id INTEGER PRIMARY KEY,
          content_sha256 TEXT,
          parsed_content_sha256 TEXT,
          parser_version TEXT NOT NULL DEFAULT '1',
          status TEXT NOT NULL DEFAULT 'pending',
          album_title TEXT,
          album_performer TEXT,
          catalog TEXT,
          disc_id TEXT,
          raw_text TEXT,
          warnings_json TEXT NOT NULL DEFAULT '[]',
          error_message TEXT,
          parsed_at TEXT,
          FOREIGN KEY(cue_file_id) REFERENCES media_files(id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS cue_tracks (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          cue_file_id INTEGER NOT NULL,
          track_number INTEGER NOT NULL,
          track_mode TEXT,
          title TEXT,
          performer TEXT,
          songwriter TEXT,
          file_reference TEXT,
          audio_file_id INTEGER,
          index00_frames INTEGER,
          index01_frames INTEGER,
          end_frames INTEGER,
          duration_frames INTEGER,
          pregap_frames INTEGER,
          postgap_frames INTEGER,
          flags_json TEXT NOT NULL DEFAULT '[]',
          isrc TEXT,
          status TEXT NOT NULL DEFAULT 'unresolved',
          warnings_json TEXT NOT NULL DEFAULT '[]',
          UNIQUE(cue_file_id, track_number),
          FOREIGN KEY(cue_file_id) REFERENCES cue_sheets(cue_file_id) ON DELETE CASCADE,
          FOREIGN KEY(audio_file_id) REFERENCES media_files(id) ON DELETE SET NULL
        );
        CREATE INDEX IF NOT EXISTS idx_cue_tracks_audio ON cue_tracks(audio_file_id);
        CREATE INDEX IF NOT EXISTS idx_cue_tracks_title ON cue_tracks(title);
        CREATE TABLE IF NOT EXISTS cue_jobs (
          id TEXT PRIMARY KEY,
          started_at TEXT NOT NULL,
          finished_at TEXT,
          status TEXT NOT NULL,
          total INTEGER NOT NULL DEFAULT 0,
          processed INTEGER NOT NULL DEFAULT 0,
          parsed INTEGER NOT NULL DEFAULT 0,
          warnings INTEGER NOT NULL DEFAULT 0,
          errors INTEGER NOT NULL DEFAULT 0,
          unresolved_tracks INTEGER NOT NULL DEFAULT 0,
          current_path TEXT,
          message TEXT
        );
        """)
        cols = {r[1] for r in c.execute("PRAGMA table_info(scan_sources)")}
        if "removed" not in cols:
            c.execute("ALTER TABLE scan_sources ADD COLUMN removed INTEGER NOT NULL DEFAULT 0")
        cue_track_cols = {r[1] for r in c.execute("PRAGMA table_info(cue_tracks)")}
        if "end_frames" not in cue_track_cols:
            c.execute("ALTER TABLE cue_tracks ADD COLUMN end_frames INTEGER")
        if "duration_frames" not in cue_track_cols:
            c.execute("ALTER TABLE cue_tracks ADD COLUMN duration_frames INTEGER")
        cue_sheet_cols = {r[1] for r in c.execute("PRAGMA table_info(cue_sheets)")}
        if "parsed_content_sha256" not in cue_sheet_cols:
            c.execute("ALTER TABLE cue_sheets ADD COLUMN parsed_content_sha256 TEXT")


@app.on_event("startup")
def startup():
    init_db()
    # A process restart cannot resume an in-memory worker. Mark stale jobs so
    # the UI and start endpoints do not mistake them for live work.
    stamp = datetime.now(timezone.utc).isoformat()
    with db() as c:
        c.execute("UPDATE scan_runs SET status='interrupted',finished_at=COALESCE(finished_at,?),message=COALESCE(message,'服务重启，扫描已中断') WHERE status='running'", (stamp,))
        c.execute("UPDATE scan_sources SET last_status='interrupted' WHERE last_status='running'")
        c.execute("UPDATE metadata_jobs SET status='interrupted',finished_at=COALESCE(finished_at,?),current_path=NULL,message='服务重启，标签任务已中断；已完成结果保留' WHERE status='running'", (stamp,))
        c.execute("UPDATE cue_jobs SET status='interrupted',finished_at=COALESCE(finished_at,?),current_path=NULL,message='服务重启，CUE 任务已中断；已完成解析结果保留' WHERE status='running'", (stamp,))


class SourceIn(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    path: str = Field(min_length=1, max_length=1024)
    media_type: str = "auto"


class SourcePatch(BaseModel):
    name: Optional[str] = None
    enabled: Optional[bool] = None
    media_type: Optional[str] = None


def allowed_path(raw: str) -> Path:
    p = Path(raw).resolve()
    for root in ROOTS:
        try:
            p.relative_to(root)
            return p
        except ValueError:
            continue
    raise HTTPException(400, f"路径必须位于已挂载扫描根目录内。当前允许根目录：{', '.join(map(str, ROOTS))}")


def classify(path: Path) -> str:
    ext = path.suffix.lower()
    if ext in AUDIO_EXT: return "music"
    if ext in VIDEO_EXT: return "video"
    if ext in IMAGE_EXT: return "image"
    return "other"


def ffprobe(path: Path) -> Optional[dict]:
    try:
        result = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries",
             "format=duration,bit_rate:stream=codec_name,codec_type,sample_rate,channels,width,height",
             "-of", "json", str(path)], capture_output=True, text=True, timeout=20
        )
        if result.returncode != 0: return None
        data = json.loads(result.stdout or "{}")
        fmt = data.get("format", {})
        streams = data.get("streams", [])
        audio = next((s for s in streams if s.get("codec_type") == "audio"), {})
        video = next((s for s in streams if s.get("codec_type") == "video"), {})
        return {
            "duration": float(fmt["duration"]) if fmt.get("duration") else None,
            "bitrate": int(fmt["bit_rate"]) if fmt.get("bit_rate") else None,
            "codec": audio.get("codec_name") or video.get("codec_name"),
            "sample_rate": int(audio["sample_rate"]) if audio.get("sample_rate") else None,
            "channels": int(audio["channels"]) if audio.get("channels") else None,
            "width": int(video["width"]) if video.get("width") else None,
            "height": int(video["height"]) if video.get("height") else None,
        }
    except Exception:
        return None


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def update_source_stats(c, source_id):
    row = c.execute("SELECT COUNT(*) n, COALESCE(SUM(size_bytes),0) b FROM media_files WHERE source_id=? AND status='online'", (source_id,)).fetchone()
    c.execute("UPDATE scan_sources SET file_count=?, total_bytes=? WHERE id=?", (row["n"], row["b"], source_id))


def run_scan(source_id: str, calculate_hash: bool = False, lock_acquired: bool = False, release_lock: bool = True):
    if not lock_acquired and not scan_lock.acquire(blocking=False):
        with db() as c:
            c.execute("UPDATE scan_sources SET last_status='queued' WHERE id=?", (source_id,))
        return
    run_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc).isoformat()
    seen = 0
    errors = 0
    logged_file_errors = 0
    last_progress_at = time.monotonic()
    current_file = "准备扫描"
    try:
        with db() as c:
            src = c.execute("SELECT * FROM scan_sources WHERE id=?", (source_id,)).fetchone()
            if not src: return
            root = Path(src["path"])
            source_media_type = src["media_type"]
            if not root.exists() or not root.is_dir():
                c.execute("UPDATE scan_sources SET last_status='offline' WHERE id=?", (source_id,))
                c.execute("INSERT INTO scan_runs(id,source_id,started_at,finished_at,status,message) VALUES(?,?,?,?,?,?)",
                          (run_id, source_id, started, datetime.now(timezone.utc).isoformat(), "offline", "目录不存在或不可访问；保留原有索引"))
                return
            c.execute("INSERT INTO scan_runs(id,source_id,started_at,status,message) VALUES(?,?,?,?,?)",
                      (run_id, source_id, started, "running", current_file))
            c.execute("UPDATE scan_sources SET last_status='running' WHERE id=?", (source_id,))
            #c.execute("UPDATE media_files SET status='not_seen' WHERE source_id=?", (source_id,))
            c.commit()

        excluded_paths = []
        traversal_errors = []

        def on_walk_error(error):
            traversal_errors.append(str(error))
            print(
                f"[Scan] Directory traversal failed: {error}",
                flush=True
            )

        for current, dirs, files in os.walk(
            root,
            followlinks=False,
            onerror=on_walk_error
        ):
            current_path = Path(current)

            kept_dirs = []
            for d in dirs:
                dir_path = current_path / d

                if dir_path.is_symlink():
                    excluded_paths.append(str(dir_path))
                    continue

                if d.lower() in EXCLUDED_DIR_NAMES:
                    excluded_paths.append(str(dir_path))
                    continue

                kept_dirs.append(d)

            dirs[:] = kept_dirs
            
            for filename in files:
                p = Path(current) / filename
                try:
                    if p.is_symlink() or not p.is_file():
                        continue
                    st = p.stat()
                    typ = classify(p)
                    if source_media_type == "music" and typ != "music":
                        continue
                    if source_media_type == "video" and typ != "video":
                        continue
                    ext = p.suffix.lower()
                    rel = str(p.relative_to(root))
                    probe_attempted = typ in ("music", "video")
                    meta = ffprobe(p) if probe_attempted else None
                    digest = sha256_file(p) if calculate_hash else None
                    if calculate_hash:
                        after_hash = p.stat()
                        if after_hash.st_size != st.st_size or after_hash.st_mtime != st.st_mtime:
                            raise OSError("文件在 SHA256 计算期间发生变化；本次跳过索引更新")
                    now = datetime.now(timezone.utc).isoformat()
                    with db() as c:
                        old = c.execute("SELECT id, size_bytes, mtime, sha256, duration, codec, sample_rate, channels, width, height, bitrate FROM media_files WHERE path=?", (str(p),)).fetchone()
                        # Preserve hash when file is unchanged; calculate only when requested or file changed.
                        unchanged = bool(old and old["size_bytes"] == st.st_size and old["mtime"] == st.st_mtime)
                        if old and not digest and unchanged:
                            digest = old["sha256"]
                        # A changed file with no new hash must lose its old hash;
                        # otherwise duplicate detection would use stale content identity.
                        if old and not digest and not unchanged:
                            digest = None
                        if probe_attempted and meta is None and old:
                            # ffprobe failed: retain previously known technical metadata.
                            probe_values = {key: old[key] for key in ("duration", "codec", "sample_rate", "channels", "width", "height", "bitrate")}
                        else:
                            # A non-audio/video file has no probe data; clear stale technical fields.
                            probe_values = meta or {}
                        c.execute("""INSERT INTO media_files
                          (source_id,path,relative_path,filename,extension,media_type,size_bytes,mtime,duration,codec,sample_rate,channels,width,height,bitrate,sha256,status,first_seen_at,last_seen_at,last_scanned_at)
                          VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                          ON CONFLICT(path) DO UPDATE SET source_id=excluded.source_id,relative_path=excluded.relative_path,
                          filename=excluded.filename,extension=excluded.extension,media_type=excluded.media_type,
                          size_bytes=excluded.size_bytes,mtime=excluded.mtime,duration=excluded.duration,codec=excluded.codec,
                          sample_rate=excluded.sample_rate,channels=excluded.channels,width=excluded.width,height=excluded.height,
                          bitrate=excluded.bitrate,sha256=excluded.sha256,status='online',
                          last_seen_at=excluded.last_seen_at,last_scanned_at=excluded.last_scanned_at""",
                          (source_id,str(p),rel,filename,ext,typ,st.st_size,st.st_mtime,probe_values.get("duration"),probe_values.get("codec"),probe_values.get("sample_rate"),probe_values.get("channels"),probe_values.get("width"),probe_values.get("height"),probe_values.get("bitrate"),digest,"online",now,now,now))
                        c.commit()
                    seen += 1
                except (PermissionError, OSError) as e:
                    errors += 1
                    if logged_file_errors < 10:
                        print(
                            f"[Scan] File access failed: {p} | "
                            f"{type(e).__name__}: {e}",
                            flush=True
                        )
                        logged_file_errors += 1
                except Exception as e:
                    errors += 1
                    if logged_file_errors < 10:
                        print(
                            f"[Scan] File processing failed: {p} | "
                            f"{type(e).__name__}: {e}",
                            flush=True
                        )
                        logged_file_errors += 1

                # Persist lightweight progress periodically so the UI can show live activity.
                now_mono = time.monotonic()
                if (seen + errors) % 20 == 0 or now_mono - last_progress_at >= 2:
                    current_file = str(p.relative_to(root))[:900]
                    with db() as c:
                        c.execute("UPDATE scan_runs SET files_seen=?,errors=?,message=? WHERE id=?",
                                  (seen, errors, current_file, run_id))
                    last_progress_at = now_mono

        # Include directory traversal failures in the total error count.
        errors += len(traversal_errors)

        finished = datetime.now(timezone.utc).isoformat()
        with db() as c:
            # Only a completed traversal marks unseen files as missing. A scan with errors does not delete records;
            # it marks them as uncertain instead.
            has_errors = errors > 0 or bool(traversal_errors)
            final_status = "completed_with_errors" if has_errors else "completed"
            new_status = "uncertain" if has_errors else "missing"

            c.execute("""
                CREATE TEMP TABLE IF NOT EXISTS scan_excluded_paths (
                    path TEXT PRIMARY KEY,
                    is_dir INTEGER NOT NULL
                )
            """)
            c.execute("DELETE FROM scan_excluded_paths")

            excluded_entries = [
                (path.rstrip(os.sep) + os.sep, 1)
                for path in excluded_paths
            ]

            c.executemany(
                "INSERT OR IGNORE INTO scan_excluded_paths(path, is_dir) VALUES(?, ?)",
                excluded_entries
            )

            c.execute("""
                UPDATE media_files
                SET status=?
                WHERE source_id=?
                  AND last_seen_at < ?
                  AND status != 'missing'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM scan_excluded_paths e
                      WHERE e.is_dir = 1
                        AND substr(media_files.path, 1, length(e.path)) = e.path
                  )
            """, (new_status, source_id, started))
            
            c.execute("UPDATE scan_sources SET last_scan_at=?,last_status=? WHERE id=?", (finished, final_status, source_id))
            summary_message = f"扫描完成：处理 {seen} 个文件，错误 {errors} 个"
            c.execute("UPDATE scan_runs SET finished_at=?,status=?,files_seen=?,errors=?,message=? WHERE id=?",
                      (finished, final_status, seen, errors, summary_message, run_id))
            update_source_stats(c, source_id)
    except Exception as e:
        with db() as c:
            c.execute("UPDATE scan_sources SET last_status='failed' WHERE id=?", (source_id,))
            c.execute("UPDATE scan_runs SET finished_at=?,status='failed',message=? WHERE id=?", (datetime.now(timezone.utc).isoformat(),str(e)[:1000],run_id))
    finally:
        if release_lock:
            scan_lock.release()


@app.get("/", response_class=HTMLResponse)
def home():
    return HTML


@app.get("/api/roots")
def roots():
    return {"roots": [str(p) for p in ROOTS]}


@app.get("/api/sources")
def list_sources():
    with db() as c:
        rows = c.execute("SELECT * FROM scan_sources WHERE removed=0 ORDER BY created_at").fetchall()
        return [dict(r) for r in rows]


@app.post("/api/sources")
def add_source(item: SourceIn):
    if item.media_type not in {"auto", "music", "video", "mixed"}:
        raise HTTPException(400, "media_type 必须为 auto/music/video/mixed")
    p = allowed_path(item.path)
    if not p.exists() or not p.is_dir():
        raise HTTPException(400, "目录不存在或容器无权访问")
    sid = str(uuid.uuid4())
    with db() as c:
        existing = c.execute("SELECT id FROM scan_sources WHERE path=?", (str(p),)).fetchone()
        if existing:
            sid = existing["id"]
            c.execute("UPDATE scan_sources SET name=?,media_type=?,enabled=1,removed=0 WHERE id=?",
                      (item.name.strip(),item.media_type,sid))
        else:
            c.execute("INSERT INTO scan_sources(id,name,path,media_type,created_at) VALUES(?,?,?,?,?)",
                      (sid,item.name.strip(),str(p),item.media_type,datetime.now(timezone.utc).isoformat()))
    return {"id": sid, "name": item.name, "path": str(p)}


@app.patch("/api/sources/{source_id}")
def patch_source(source_id: str, item: SourcePatch):
    fields, values = [], []
    if item.name is not None: fields.append("name=?"); values.append(item.name.strip())
    if item.enabled is not None: fields.append("enabled=?"); values.append(int(item.enabled))
    if item.media_type is not None:
        if item.media_type not in {"auto", "music", "video", "mixed"}: raise HTTPException(400, "无效媒体类型")
        fields.append("media_type=?"); values.append(item.media_type)
    if not fields: return {"ok": True}
    values.append(source_id)
    with db() as c:
        cur = c.execute(f"UPDATE scan_sources SET {','.join(fields)} WHERE id=?", values)
        if not cur.rowcount: raise HTTPException(404, "扫描源不存在")
    return {"ok": True}


@app.delete("/api/sources/{source_id}")
def delete_source(source_id: str, delete_index: bool = False):
    with db() as c:
        if not c.execute("SELECT 1 FROM scan_sources WHERE id=?", (source_id,)).fetchone(): raise HTTPException(404, "扫描源不存在")
        # Default behavior removes only the source configuration; indexed files are retained as detached records.
        if delete_index:
            c.execute("DELETE FROM media_files WHERE source_id=?", (source_id,))
        else:
            c.execute("UPDATE media_files SET status='source_removed' WHERE source_id=?", (source_id,))
        # Soft-remove the source so its historical index remains referentially valid.
        c.execute("UPDATE scan_sources SET removed=1,enabled=0,last_status='source_removed' WHERE id=?", (source_id,))
    return {"ok": True, "index_deleted": delete_index}


@app.post("/api/sources/{source_id}/scan")
def scan_source(source_id: str, background: BackgroundTasks, calculate_hash: bool = False):
    if not scan_lock.acquire(blocking=False):
        raise HTTPException(409, "当前已有扫描任务运行，请稍后再提交")
    try:
        with db() as c:
            src = c.execute("SELECT * FROM scan_sources WHERE id=?", (source_id,)).fetchone()
            if not src or src["removed"]: raise HTTPException(404, "扫描源不存在")
            if not src["enabled"]: raise HTTPException(409, "扫描源已暂停")
        background.add_task(run_scan, source_id, calculate_hash, True)
    except Exception:
        scan_lock.release()
        raise
    return {"accepted": True, "message": "扫描任务已提交", "calculate_hash": calculate_hash}


@app.post("/api/scan-all")
def scan_all(background: BackgroundTasks):
    if not scan_lock.acquire(blocking=False):
        raise HTTPException(409, "当前已有扫描任务运行，请稍后再提交")
    try:
        with db() as c:
            ids = [r[0] for r in c.execute("SELECT id FROM scan_sources WHERE enabled=1 AND removed=0")]
        background.add_task(run_scan_all, ids)
    except Exception:
        scan_lock.release()
        raise
    return {"accepted": True, "sources_queued": len(ids)}


def run_scan_all(source_ids):
    try:
        for sid in source_ids:
            with db() as c:
                row = c.execute("SELECT enabled,removed FROM scan_sources WHERE id=?", (sid,)).fetchone()
                if not row or not row["enabled"] or row["removed"]:
                    continue
                c.execute("UPDATE scan_sources SET last_status='queued' WHERE id=?", (sid,))
            run_scan(sid, False, lock_acquired=True, release_lock=False)
    finally:
        scan_lock.release()


@app.post("/api/hash-missing")
def hash_missing(background: BackgroundTasks):
    if not hash_lock.acquire(blocking=False):
        raise HTTPException(409, "SHA256 计算任务已经运行")
    try:
        background.add_task(run_hash_missing, True)
    except Exception:
        hash_lock.release()
        raise
    return {"accepted": True, "message": "哈希计算任务已提交；同一时间只运行一个哈希任务"}


def run_hash_missing(lock_acquired=False):
    if not lock_acquired and not hash_lock.acquire(blocking=False):
        return
    try:
        with db() as c:
            rows = c.execute("SELECT id,path,size_bytes,mtime FROM media_files WHERE sha256 IS NULL AND status='online'").fetchall()
        for row in rows:
            path = Path(row["path"])
            try:
                before = path.stat()
                if before.st_size != row["size_bytes"] or before.st_mtime != row["mtime"]:
                    continue
                digest = sha256_file(path)
                after = path.stat()
                if before.st_size != after.st_size or before.st_mtime != after.st_mtime:
                    continue
                with db() as c:
                    c.execute("UPDATE media_files SET sha256=? WHERE id=? AND size_bytes=? AND mtime=? AND sha256 IS NULL",
                              (digest,row["id"],row["size_bytes"],row["mtime"]))
            except Exception as exc:
                print(f"[Hash] Failed: {path} | {type(exc).__name__}: {exc}", flush=True)
    finally:
        hash_lock.release()



def _metadata_exclusion_sql(path_expression="f.path"):
    """Return SQL predicates and parameters excluding configured system directories.

    Matching is performed against complete path components, case-insensitively,
    so names such as ``.@__thumb`` are excluded without matching similarly named
    ordinary directories.
    """
    names = sorted(EXCLUDED_DIR_NAMES)
    if not names:
        return "1=1", []
    predicates = [
        f"instr(lower('/' || replace({path_expression}, char(92), '/') || '/'), ?) = 0"
        for _ in names
    ]
    return " AND ".join(predicates), [f"/{name}/" for name in names]


def _tag_text(tags, keys):
    """Return the first non-empty tag value as plain text."""
    for key in keys:
        value = tags.get(key)
        if value is None:
            continue

        if isinstance(value, (list, tuple)):
            value = " / ".join(
                str(x) for x in value if str(x).strip()
            )
        else:
            value = str(value)

        value = value.strip()
        if value:
            return value[:2000]

    return None


def _extract_music_tags(path):
    """Read format-specific raw tags and normalized tags without modifying the file."""
    from mutagen import File as MutagenFile

    raw_audio = MutagenFile(str(path), easy=False)
    if raw_audio is None:
        return None
    easy_audio = MutagenFile(str(path), easy=True)
    easy_tags = (easy_audio.tags or {}) if easy_audio is not None else {}
    source_tags = raw_audio.tags or {}
    raw_tags = {}
    for key in source_tags.keys():
        value = source_tags.get(key)
        if isinstance(value, (list, tuple)):
            raw_tags[str(key)] = [str(item)[:4000] for item in value[:100]]
        else:
            raw_tags[str(key)] = str(value)[:4000]

    return {
        "title": _tag_text(easy_tags, ["title"]),
        "artist": _tag_text(easy_tags, ["artist"]),
        "album": _tag_text(easy_tags, ["album"]),
        "album_artist": _tag_text(easy_tags, ["albumartist", "album artist", "album_artist"]),
        "date": _tag_text(easy_tags, ["date", "originaldate", "year"]),
        "genre": _tag_text(easy_tags, ["genre"]),
        "track_number": _tag_text(easy_tags, ["tracknumber", "track"]),
        "disc_number": _tag_text(easy_tags, ["discnumber", "disc"]),
        "composer": _tag_text(easy_tags, ["composer"]),
        "comment": _tag_text(easy_tags, ["comment", "description"]),
        "raw_json": json.dumps({
            "tag_format": type(source_tags).__name__,
            "tags": raw_tags
        }, ensure_ascii=False)
    }


def _metadata_pause_checkpoint(job_id):
    """Wait between files when a pause has been requested."""
    if metadata_resume_event.is_set():
        return
    with db() as c:
        c.execute(
            "UPDATE metadata_jobs SET status='paused',message='任务已暂停，等待继续' WHERE id=?",
            (job_id,)
        )
    while not metadata_resume_event.wait(timeout=1):
        pass
    with db() as c:
        c.execute(
            "UPDATE metadata_jobs SET status='running',message='任务已恢复' WHERE id=?",
            (job_id,)
        )


def run_metadata_scan(limit=20, file_ids=None, lock_acquired=False):
    """Process a stable candidate snapshot; retry only the supplied file IDs."""
    if not lock_acquired and not metadata_lock.acquire(blocking=False):
        return

    job_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc).isoformat()
    processed = extracted = missing_basic = errors = 0
    current_path = "准备读取音乐标签"

    try:
        with db() as c:
            exclusion_sql, exclusion_args = _metadata_exclusion_sql("f.path")
            if file_ids is not None:
                ids = list(dict.fromkeys(int(value) for value in file_ids))
                if ids:
                    placeholders = ",".join("?" for _ in ids)
                    rows = c.execute(
                        f"""SELECT f.id,f.path FROM media_files f
                            WHERE f.id IN ({placeholders})
                              AND f.media_type='music' AND f.status='online'
                              AND {exclusion_sql}
                            ORDER BY f.id""",
                        (*ids, *exclusion_args)
                    ).fetchall()
                else:
                    rows = []
            else:
                rows = c.execute(
                    f"""SELECT f.id,f.path FROM media_files f
                        LEFT JOIN music_metadata m ON m.file_id=f.id
                        LEFT JOIN metadata_failures mf ON mf.file_id=f.id
                        WHERE f.media_type='music' AND f.status='online'
                          AND m.file_id IS NULL AND mf.file_id IS NULL
                          AND {exclusion_sql}
                        ORDER BY f.id LIMIT ?""",
                    (*exclusion_args, max(1, min(int(limit), 20)))
                ).fetchall()

            total = len(rows)
            c.execute(
                """INSERT INTO metadata_jobs
                   (id,started_at,status,total,current_path,message)
                   VALUES(?,?,?,?,?,?)""",
                (job_id, started, "running", total, current_path,
                 "只读提取标签；每批最多20首，降低 NAS 负载")
            )

        for row in rows:
            _metadata_pause_checkpoint(job_id)
            path = Path(row["path"])
            current_path = str(path)
            try:
                if not path.is_file():
                    raise FileNotFoundError("文件不存在或不可访问")
                tags = _extract_music_tags(path)
                if tags is None:
                    tags = {key: None for key in (
                        "title", "artist", "album", "album_artist", "date",
                        "genre", "track_number", "disc_number", "composer", "comment"
                    )}
                    tags["raw_json"] = json.dumps(
                        {"status": "unsupported_or_no_mutagen_handler"},
                        ensure_ascii=False
                    )

                if not tags.get("title") or not tags.get("artist") or not tags.get("album"):
                    missing_basic += 1

                with db() as c:
                    c.execute(
                        """INSERT INTO music_metadata
                           (file_id,title,artist,album,album_artist,date,genre,
                            track_number,disc_number,composer,comment,raw_json,extracted_at)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                           ON CONFLICT(file_id) DO NOTHING""",
                        (
                            row["id"], tags.get("title"), tags.get("artist"),
                            tags.get("album"), tags.get("album_artist"),
                            tags.get("date"), tags.get("genre"),
                            tags.get("track_number"), tags.get("disc_number"),
                            tags.get("composer"), tags.get("comment"),
                            tags.get("raw_json", "{}"),
                            datetime.now(timezone.utc).isoformat()
                        )
                    )
                    c.execute("DELETE FROM metadata_failures WHERE file_id=?", (row["id"],))
                extracted += 1
            except Exception as exc:
                errors += 1
                with db() as c:
                    c.execute(
                        """INSERT INTO metadata_failures
                           (file_id,error_type,error_message,failed_at,attempts)
                           VALUES(?,?,?,?,1)
                           ON CONFLICT(file_id) DO UPDATE SET
                             error_type=excluded.error_type,
                             error_message=excluded.error_message,
                             failed_at=excluded.failed_at,
                             attempts=metadata_failures.attempts+1""",
                        (row["id"], type(exc).__name__, str(exc)[:2000],
                         datetime.now(timezone.utc).isoformat())
                    )
                if errors <= 5:
                    print(
                        f"[Metadata] Failed: {path} | {type(exc).__name__}: {exc}",
                        flush=True
                    )

            processed += 1
            with db() as c:
                c.execute(
                    """UPDATE metadata_jobs
                       SET processed=?,extracted=?,missing_basic=?,errors=?,current_path=?
                       WHERE id=?""",
                    (processed, extracted, missing_basic, errors, current_path[:1500], job_id)
                )
            time.sleep(0.5)
            if processed % 20 == 0 and processed < total:
                for _ in range(5):
                    _metadata_pause_checkpoint(job_id)
                    time.sleep(1)

        finished = datetime.now(timezone.utc).isoformat()
        status = "completed_with_errors" if errors else "completed"
        message = (
            f"标签读取完成：处理 {processed} 个，成功 {extracted} 个，"
            f"基础标签缺失 {missing_basic} 个，错误 {errors} 个"
        )
        with db() as c:
            c.execute(
                """UPDATE metadata_jobs SET finished_at=?,status=?,processed=?,
                   extracted=?,missing_basic=?,errors=?,current_path=NULL,message=?
                   WHERE id=?""",
                (finished,status,processed,extracted,missing_basic,errors,message,job_id)
            )
    except Exception as exc:
        with db() as c:
            c.execute(
                """UPDATE metadata_jobs SET finished_at=?,status='failed',
                   current_path=NULL,message=? WHERE id=?""",
                (datetime.now(timezone.utc).isoformat(), str(exc)[:2000], job_id)
            )
    finally:
        metadata_lock.release()


@app.post("/api/metadata/start")
def metadata_start(background: BackgroundTasks):
    if not metadata_lock.acquire(blocking=False):
        raise HTTPException(409, "音乐标签提取任务已经在运行")
    try:
        try:
            import mutagen  # noqa: F401
        except ImportError:
            raise HTTPException(503, "缺少 Mutagen 依赖，请重新构建应用镜像")

        exclusion_sql, exclusion_args = _metadata_exclusion_sql("f.path")
        with db() as c:
            count = c.execute(
                f"""SELECT COUNT(*) FROM media_files f
                    LEFT JOIN music_metadata m ON m.file_id=f.id
                    LEFT JOIN metadata_failures mf ON mf.file_id=f.id
                    WHERE f.media_type='music' AND f.status='online'
                      AND m.file_id IS NULL AND mf.file_id IS NULL
                      AND {exclusion_sql}""", exclusion_args
            ).fetchone()[0]
        if count == 0:
            raise HTTPException(400, "没有尚未提取标签的在线音乐文件")
        sample_count = min(count, 20)
        background.add_task(run_metadata_scan, 20, None, True)
        return {"accepted": True, "total": sample_count,
                "message": f"抽样标签提取任务已提交，本次最多处理 {sample_count} 首音乐"}
    except Exception:
        metadata_lock.release()
        raise



@app.post("/api/metadata/pause")
def metadata_pause():
    if not metadata_lock.locked():
        raise HTTPException(409, "当前没有运行中的标签提取任务")
    metadata_resume_event.clear()
    return {"accepted": True, "message": "已请求暂停；当前文件处理完成后暂停"}


@app.post("/api/metadata/resume")
def metadata_resume():
    if not metadata_lock.locked():
        raise HTTPException(409, "当前没有可继续的标签提取任务")
    metadata_resume_event.set()
    return {"accepted": True, "message": "已请求继续标签提取任务"}


@app.post("/api/metadata/retry-failed")
def metadata_retry_failed(background: BackgroundTasks):
    """Retry a fixed snapshot of failed IDs; do not clear failures before success."""
    if not metadata_lock.acquire(blocking=False):
        raise HTTPException(409, "音乐标签提取任务已经在运行")
    try:
        try:
            import mutagen  # noqa: F401
        except ImportError:
            raise HTTPException(503, "缺少 Mutagen 依赖，请重新构建应用镜像")
        exclusion_sql, exclusion_args = _metadata_exclusion_sql("f.path")
        with db() as c:
            rows = c.execute(
                f"""SELECT f.id FROM metadata_failures mf
                    JOIN media_files f ON f.id=mf.file_id
                    LEFT JOIN music_metadata m ON m.file_id=f.id
                    WHERE f.media_type='music' AND f.status='online'
                      AND m.file_id IS NULL AND {exclusion_sql}
                    ORDER BY mf.failed_at,f.id LIMIT 20""", exclusion_args
            ).fetchall()
        retry_ids = [int(row["id"]) for row in rows]
        if not retry_ids:
            raise HTTPException(400, "没有可重试的标签读取失败文件")
        background.add_task(run_metadata_scan, 20, retry_ids, True)
        return {"accepted": True, "total": len(retry_ids),
                "message": f"已提交 {len(retry_ids)} 个指定失败文件的重试；成功后才清除对应失败记录"}
    except Exception:
        metadata_lock.release()
        raise



CUE_PARSER_VERSION = "1"
CUE_MAX_BYTES = 2 * 1024 * 1024


def _decode_cue(data: bytes) -> str:
    """Decode common CUE encodings without changing the source file."""
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        return data.decode("utf-16")
    for encoding in ("utf-8-sig", "gb18030", "cp1252"):
        try:
            return data.decode(encoding)
        except UnicodeDecodeError:
            continue
    return data.decode("latin-1")


def _cue_time_to_frames(value: str) -> int:
    match = re.fullmatch(r"(\d+):(\d{2}):(\d{2})", value.strip())
    if not match:
        raise ValueError(f"无效时间格式：{value}")
    minutes, seconds, frames = map(int, match.groups())
    if seconds >= 60 or frames >= 75:
        raise ValueError(f"时间超出范围：{value}")
    return (minutes * 60 + seconds) * 75 + frames


def _cue_unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        return value[1:-1].replace('""', '"').strip()
    return value


def parse_cue_text(text: str) -> dict:
    """Parse the useful Red Book CUE subset; return data, never touch files."""
    album = {"title": None, "performer": None, "catalog": None, "disc_id": None}
    tracks = []
    current = None
    current_file = None
    warnings = []
    errors = []

    for line_no, raw_line in enumerate(text.splitlines(), 1):
        line = raw_line.strip()
        if not line or line.startswith(";"):
            continue
        parts = line.split(None, 1)
        command = parts[0].upper()
        rest = parts[1].strip() if len(parts) > 1 else ""

        if command == "FILE":
            match = re.match(r'^FILE\s+(?:"((?:[^"]|"")*)"|(\S+))\s+(\S+)\s*$', line, re.I)
            if not match:
                errors.append(f"第 {line_no} 行：FILE 指令格式无效")
                current_file = None
            else:
                current_file = (match.group(1).replace('""', '"') if match.group(1) is not None else match.group(2))
            continue

        if command == "TRACK":
            match = re.fullmatch(r"TRACK\s+(\d{1,3})\s+(\S+)", line, re.I)
            if not match:
                errors.append(f"第 {line_no} 行：TRACK 指令格式无效")
                current = None
                continue
            if current_file is None:
                errors.append(f"第 {line_no} 行：TRACK 前缺少 FILE 指令")
                current = None
                continue
            number = int(match.group(1))
            if any(t["track_number"] == number for t in tracks):
                errors.append(f"第 {line_no} 行：重复的曲目编号 {number}")
                current = None
                continue
            current = {
                "track_number": number, "track_mode": match.group(2).upper(),
                "title": None, "performer": None, "songwriter": None,
                "file_reference": current_file, "index00_frames": None,
                "index01_frames": None, "pregap_frames": None,
                "postgap_frames": None, "flags": [], "isrc": None,
                "warnings": []
            }
            tracks.append(current)
            continue

        if command in {"TITLE", "PERFORMER", "SONGWRITER"}:
            value = _cue_unquote(rest)
            key = command.lower()
            if current is None:
                if key in ("title", "performer"):
                    album[key] = value or None
                elif value:
                    warnings.append(f"第 {line_no} 行：专辑级 SONGWRITER 暂不单独保存")
            else:
                current[key] = value or None
            continue

        if command == "CATALOG":
            album["catalog"] = rest or None
            continue
        if command == "DISCID":
            album["disc_id"] = rest or None
            continue
        if command == "INDEX":
            if current is None:
                warnings.append(f"第 {line_no} 行：TRACK 外出现 INDEX，已忽略")
                continue
            match = re.fullmatch(r"INDEX\s+(\d{2})\s+(\S+)", line, re.I)
            if not match:
                current["warnings"].append(f"第 {line_no} 行：INDEX 格式无效")
                continue
            try:
                frames = _cue_time_to_frames(match.group(2))
                index_no = int(match.group(1))
                if index_no == 0:
                    current["index00_frames"] = frames
                elif index_no == 1:
                    current["index01_frames"] = frames
                else:
                    current["warnings"].append(f"第 {line_no} 行：INDEX {index_no:02d} 已保留为未支持项目")
            except ValueError as exc:
                current["warnings"].append(f"第 {line_no} 行：{exc}")
            continue
        if command in {"PREGAP", "POSTGAP"}:
            if current is None:
                warnings.append(f"第 {line_no} 行：{command} 出现在 TRACK 外，已忽略")
                continue
            try:
                current[command.lower() + "_frames"] = _cue_time_to_frames(rest)
            except ValueError as exc:
                current["warnings"].append(f"第 {line_no} 行：{exc}")
            continue
        if command == "FLAGS":
            if current is not None:
                current["flags"] = rest.split()
            continue
        if command == "ISRC":
            if current is not None:
                current["isrc"] = rest or None
            continue
        if command == "REM":
            continue
        if command == "CDTEXTFILE":
            continue
        warnings.append(f"第 {line_no} 行：未处理的指令 {command}")

    if not tracks:
        errors.append("CUE 中没有可解析的 TRACK")
    for track in tracks:
        if not track.get("file_reference"):
            track["warnings"].append("缺少关联的 FILE")
        if track.get("index01_frames") is None:
            track["warnings"].append("缺少 INDEX 01，无法确定曲目起点")
    if errors:
        raise ValueError("；".join(errors[:20]))
    return {"album": album, "tracks": tracks, "warnings": warnings}


def _resolve_cue_audio(cue_path: Path, source_root: Path, file_reference: str):
    """Resolve a CUE FILE reference inside its scan source; never open it."""
    if not file_reference:
        return None, "missing_reference"
    candidate = Path(file_reference)
    if candidate.is_absolute():
        return None, "outside_source"
    try:
        resolved = (cue_path.parent / candidate).resolve(strict=False)
        resolved.relative_to(source_root.resolve())
    except (OSError, ValueError):
        return None, "outside_source"
    return str(resolved), None


def run_cue_scan(lock_acquired=False):
    if not lock_acquired:
        if not scan_lock.acquire(blocking=False):
            return
        if not cue_lock.acquire(blocking=False):
            scan_lock.release()
            return
    job_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc).isoformat()
    processed = parsed = warning_count = errors = unresolved = 0
    current_path = "准备解析 CUE"
    try:
        with db() as c:
            rows = c.execute("""
                SELECT f.id, f.path, f.source_id, s.path AS source_path
                FROM media_files f JOIN scan_sources s ON s.id=f.source_id
                WHERE f.extension='.cue' AND f.status='online' AND s.removed=0
                ORDER BY f.path
            """).fetchall()
            c.execute("""INSERT INTO cue_jobs
                (id,started_at,status,total,current_path,message)
                VALUES(?,?,?,?,?,?)""",
                (job_id, started, "running", len(rows), current_path, "只读解析 CUE 文件"))

        for row in rows:
            cue_path = Path(row["path"])
            current_path = str(cue_path)
            processed += 1
            digest = None
            cue_text = None
            try:
                if not cue_path.is_file():
                    raise FileNotFoundError("CUE 文件不存在或不可访问")
                size = cue_path.stat().st_size
                if size > CUE_MAX_BYTES:
                    raise ValueError(f"CUE 文件超过 {CUE_MAX_BYTES // 1024 // 1024} MB 限制")
                raw_bytes = cue_path.read_bytes()
                cue_text = _decode_cue(raw_bytes)
                digest = hashlib.sha256(raw_bytes).hexdigest()
                parsed_data = parse_cue_text(cue_text)
                resolved_tracks = []
                local_unresolved = 0
                for track in parsed_data["tracks"]:
                    audio_path, path_error = _resolve_cue_audio(
                        cue_path, Path(row["source_path"]), track.get("file_reference")
                    )
                    audio_row = None
                    status = "unresolved"
                    if path_error:
                        track["warnings"].append("FILE 引用不在扫描源内或路径无效")
                    elif audio_path:
                        with db() as c:
                            audio_row = c.execute("""
                                SELECT id,duration FROM media_files
                                WHERE path=? AND media_type='music' AND status='online'
                            """, (audio_path,)).fetchone()
                        if audio_row:
                            status = "linked"
                        else:
                            track["warnings"].append("引用的音频文件尚未索引或当前不可用")
                    if status != "linked":
                        local_unresolved += 1
                    resolved_tracks.append((track, audio_row["id"] if audio_row else None,
                                            audio_row["duration"] if audio_row else None, status))

                # CUE INDEX 01 values are 75 Hz frame offsets. A track ends at
                # the next INDEX 01 in the same FILE, or at that audio file's
                # probed duration for the final track in that file.
                for track_index, (track, audio_id, audio_duration, status) in enumerate(resolved_tracks):
                    next_same_file = next((item[0] for item in resolved_tracks[track_index + 1:]
                                           if item[0].get("file_reference") == track.get("file_reference")
                                           and item[0].get("index01_frames") is not None), None)
                    end_frames = None
                    if next_same_file and next_same_file.get("index01_frames") is not None:
                        end_frames = next_same_file["index01_frames"]
                    elif audio_duration is not None and audio_duration > 0:
                        end_frames = round(float(audio_duration) * 75)
                    start_frames = track.get("index01_frames")
                    track["end_frames"] = end_frames if end_frames is not None and start_frames is not None and end_frames >= start_frames else None
                    track["duration_frames"] = (track["end_frames"] - start_frames
                                                if track["end_frames"] is not None and start_frames is not None
                                                else None)
                    if end_frames is not None and start_frames is not None and end_frames < start_frames:
                        track["warnings"].append("曲目结束位置早于起始位置，未计算时长")

                with db() as c:
                    c.execute("""INSERT INTO cue_sheets
                        (cue_file_id,content_sha256,parsed_content_sha256,parser_version,status,album_title,
                         album_performer,catalog,disc_id,raw_text,warnings_json,
                         error_message,parsed_at)
                        VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL,?)
                        ON CONFLICT(cue_file_id) DO UPDATE SET
                          content_sha256=excluded.content_sha256,
                          parsed_content_sha256=excluded.parsed_content_sha256,
                          parser_version=excluded.parser_version,status=excluded.status,
                          album_title=excluded.album_title,album_performer=excluded.album_performer,
                          catalog=excluded.catalog,disc_id=excluded.disc_id,
                          raw_text=excluded.raw_text,warnings_json=excluded.warnings_json,
                          error_message=NULL,parsed_at=excluded.parsed_at""",
                        (row["id"], digest, digest, CUE_PARSER_VERSION,
                         "parsed_with_warnings" if parsed_data["warnings"] or any(t["warnings"] for t,_,_,_ in resolved_tracks) else "parsed",
                         parsed_data["album"]["title"], parsed_data["album"]["performer"],
                         parsed_data["album"]["catalog"], parsed_data["album"]["disc_id"],
                         cue_text, json.dumps(parsed_data["warnings"], ensure_ascii=False),
                         datetime.now(timezone.utc).isoformat()))
                    c.execute("DELETE FROM cue_tracks WHERE cue_file_id=?", (row["id"],))
                    for track, audio_id, audio_duration, status in resolved_tracks:
                        c.execute("""INSERT INTO cue_tracks
                            (cue_file_id,track_number,track_mode,title,performer,songwriter,
                             file_reference,audio_file_id,index00_frames,index01_frames,
                             end_frames,duration_frames,pregap_frames,postgap_frames,
                             flags_json,isrc,status,warnings_json)
                            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                            (row["id"],track["track_number"],track["track_mode"],
                             track["title"],track["performer"],track["songwriter"],
                             track["file_reference"],audio_id,track["index00_frames"],
                             track["index01_frames"],track.get("end_frames"),track.get("duration_frames"),
                             track["pregap_frames"],track["postgap_frames"],
                             json.dumps(track["flags"],ensure_ascii=False),track["isrc"],
                             status,json.dumps(track["warnings"],ensure_ascii=False)))
                parsed += 1
                warning_count += len(parsed_data["warnings"]) + sum(len(t["warnings"]) for t,_,_,_ in resolved_tracks)
                unresolved += local_unresolved
            except Exception as exc:
                errors += 1
                # Preserve the last successfully parsed track snapshot on failure.
                with db() as c:
                    c.execute("""INSERT INTO cue_sheets
                        (cue_file_id,content_sha256,raw_text,parser_version,status,error_message,parsed_at)
                        VALUES(?,?,?,?,?,?,?)
                        ON CONFLICT(cue_file_id) DO UPDATE SET
                          content_sha256=COALESCE(excluded.content_sha256,cue_sheets.content_sha256),
                          raw_text=COALESCE(excluded.raw_text,cue_sheets.raw_text),
                          parser_version=excluded.parser_version,status='parse_error',
                          error_message=excluded.error_message,parsed_at=excluded.parsed_at""",
                        (row["id"], digest, cue_text, CUE_PARSER_VERSION, "parse_error",
                         str(exc)[:2000], datetime.now(timezone.utc).isoformat()))
                if errors <= 10:
                    print(f"[CUE] Failed: {cue_path} | {type(exc).__name__}: {exc}", flush=True)

            with db() as c:
                c.execute("""UPDATE cue_jobs SET processed=?,parsed=?,warnings=?,errors=?,
                    unresolved_tracks=?,current_path=? WHERE id=?""",
                    (processed, parsed, warning_count, errors, unresolved,
                     current_path[:1500], job_id))

        finished = datetime.now(timezone.utc).isoformat()
        status = "completed_with_errors" if errors else "completed"
        message = (f"CUE 解析完成：处理 {processed} 个，成功 {parsed} 个，"
                   f"警告 {warning_count} 条，未关联曲目 {unresolved} 首，错误 {errors} 个")
        with db() as c:
            c.execute("""UPDATE cue_jobs SET finished_at=?,status=?,processed=?,parsed=?,
                warnings=?,errors=?,unresolved_tracks=?,current_path=NULL,message=? WHERE id=?""",
                (finished,status,processed,parsed,warning_count,errors,unresolved,message,job_id))
    except Exception as exc:
        with db() as c:
            c.execute("""UPDATE cue_jobs SET finished_at=?,status='failed',current_path=NULL,
                message=? WHERE id=?""",
                (datetime.now(timezone.utc).isoformat(),str(exc)[:2000],job_id))
    finally:
        cue_lock.release()
        scan_lock.release()


@app.post("/api/cue/start")
def cue_start(background: BackgroundTasks):
    if not scan_lock.acquire(blocking=False):
        raise HTTPException(409, "目录扫描或 CUE 任务正在运行，请稍后再试")
    if not cue_lock.acquire(blocking=False):
        scan_lock.release()
        raise HTTPException(409, "CUE 解析任务已经在运行")
    try:
        with db() as c:
            count = c.execute("""SELECT COUNT(*) FROM media_files
                WHERE extension='.cue' AND status='online'""").fetchone()[0]
        if not count:
            raise HTTPException(400, "索引中没有在线 CUE 文件；请先完成目录扫描")
        background.add_task(run_cue_scan, True)
    except Exception:
        cue_lock.release()
        scan_lock.release()
        raise
    return {"accepted": True, "total": count, "message": f"已提交 {count} 个 CUE 文件的只读解析任务"}


@app.get("/api/cue/status")
def cue_status():
    with db() as c:
        row = c.execute("SELECT * FROM cue_jobs ORDER BY started_at DESC LIMIT 1").fetchone()
        return dict(row) if row else {"status": "never", "message": "尚未解析 CUE"}


@app.get("/api/cue/summary")
def cue_summary():
    with db() as c:
        cue_files = c.execute("SELECT COUNT(*) FROM media_files WHERE extension='.cue' AND status='online'").fetchone()[0]
        parsed_files = c.execute("""SELECT COUNT(*) FROM cue_sheets cs
            JOIN media_files cf ON cf.id=cs.cue_file_id
            WHERE cf.status='online' AND cf.extension='.cue'
              AND cs.status IN ('parsed','parsed_with_warnings')""").fetchone()[0]
        tracks = c.execute("""SELECT COUNT(*) FROM cue_tracks ct
            JOIN media_files cf ON cf.id=ct.cue_file_id
            WHERE cf.status='online' AND cf.extension='.cue'""").fetchone()[0]
        linked = c.execute("""SELECT COUNT(*) FROM cue_tracks ct
            JOIN media_files cf ON cf.id=ct.cue_file_id
            JOIN media_files af ON af.id=ct.audio_file_id
            WHERE cf.status='online' AND cf.extension='.cue'
              AND ct.status='linked' AND af.status='online'""").fetchone()[0]
        unresolved = max(0, tracks - linked)
        failed = c.execute("""SELECT COUNT(*) FROM cue_sheets cs
            JOIN media_files cf ON cf.id=cs.cue_file_id
            WHERE cf.status='online' AND cf.extension='.cue' AND cs.status='parse_error'""").fetchone()[0]
        return {"cue_files":cue_files,"parsed_files":parsed_files,"tracks":tracks,
                "linked_tracks":linked,"unresolved_tracks":unresolved,"parse_errors":failed}


@app.get("/api/cue/tracks")
def cue_tracks(q: str = "", limit: int = 100, offset: int = 0):
    limit = max(1, min(limit, 500)); offset = max(0, offset)
    sql = """SELECT cs.cue_file_id,cf.path AS cue_path,cs.album_title,cs.album_performer,
        ct.track_number,ct.track_mode,ct.title,ct.performer,ct.songwriter,
        ct.file_reference,ct.audio_file_id,af.path AS audio_path,
        ct.index00_frames,ct.index01_frames,ct.end_frames,ct.duration_frames,
        ct.pregap_frames,ct.postgap_frames,
        ct.isrc,ct.status,ct.warnings_json,
        CASE WHEN ct.status='linked' AND af.status='online' THEN 'linked' ELSE 'unresolved' END AS current_link_status
        FROM cue_tracks ct JOIN cue_sheets cs ON cs.cue_file_id=ct.cue_file_id
        JOIN media_files cf ON cf.id=ct.cue_file_id
        LEFT JOIN media_files af ON af.id=ct.audio_file_id WHERE cf.status='online'"""
    args = []
    if q:
        like = f"%{q}%"
        sql += " AND (ct.title LIKE ? OR ct.performer LIKE ? OR cs.album_title LIKE ? OR cf.path LIKE ? OR ct.file_reference LIKE ?)"
        args.extend([like] * 5)
    sql += " ORDER BY cf.path,ct.track_number LIMIT ? OFFSET ?"
    args.extend([limit, offset])
    with db() as c:
        return [dict(r) for r in c.execute(sql, args).fetchall()]


@app.get("/api/metadata/status")
def metadata_status():
    with db() as c:
        row = c.execute("SELECT * FROM metadata_jobs ORDER BY started_at DESC LIMIT 1").fetchone()
        return dict(row) if row else {"status": "never", "message": "尚未提取音乐标签"}


@app.get("/api/metadata/summary")
def metadata_summary():
    exclusion_sql, exclusion_args = _metadata_exclusion_sql("f.path")
    with db() as c:
        total = c.execute(
            f"SELECT COUNT(*) FROM media_files f WHERE f.media_type='music' AND f.status='online' AND {exclusion_sql}",
            exclusion_args
        ).fetchone()[0]
        extracted = c.execute(
            f"SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id WHERE f.media_type='music' AND f.status='online' AND {exclusion_sql}",
            exclusion_args
        ).fetchone()[0]
        missing = c.execute(
            f"""SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id
              WHERE f.media_type='music' AND f.status='online' AND {exclusion_sql}
                AND (NULLIF(TRIM(m.title),'') IS NULL
                  OR NULLIF(TRIM(m.artist),'') IS NULL
                  OR NULLIF(TRIM(m.album),'') IS NULL)""",
            exclusion_args
        ).fetchone()[0]
        no_title = c.execute(
            f"""SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id
              WHERE f.status='online' AND f.media_type='music' AND {exclusion_sql}
                AND NULLIF(TRIM(m.title),'') IS NULL""",
            exclusion_args
        ).fetchone()[0]
        no_artist = c.execute(
            f"""SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id
              WHERE f.status='online' AND f.media_type='music' AND {exclusion_sql}
                AND NULLIF(TRIM(m.artist),'') IS NULL""",
            exclusion_args
        ).fetchone()[0]
        no_album = c.execute(
            f"""SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id
              WHERE f.status='online' AND f.media_type='music' AND {exclusion_sql}
                AND NULLIF(TRIM(m.album),'') IS NULL""",
            exclusion_args
        ).fetchone()[0]
        field_counts = c.execute(
            f"""SELECT
              SUM(CASE WHEN NULLIF(TRIM(m.title),'') IS NULL THEN 1 ELSE 0 END) missing_title,
              SUM(CASE WHEN NULLIF(TRIM(m.artist),'') IS NULL THEN 1 ELSE 0 END) missing_artist,
              SUM(CASE WHEN NULLIF(TRIM(m.album),'') IS NULL THEN 1 ELSE 0 END) missing_album,
              SUM(CASE WHEN NULLIF(TRIM(m.album_artist),'') IS NULL THEN 1 ELSE 0 END) missing_album_artist,
              SUM(CASE WHEN NULLIF(TRIM(m.composer),'') IS NULL THEN 1 ELSE 0 END) missing_composer,
              SUM(CASE WHEN NULLIF(TRIM(m.genre),'') IS NULL THEN 1 ELSE 0 END) missing_genre,
              SUM(CASE WHEN NULLIF(TRIM(m.date),'') IS NULL THEN 1 ELSE 0 END) missing_date,
              SUM(CASE WHEN NULLIF(TRIM(m.track_number),'') IS NULL THEN 1 ELSE 0 END) missing_track_number,
              SUM(CASE WHEN NULLIF(TRIM(m.disc_number),'') IS NULL THEN 1 ELSE 0 END) missing_disc_number,
              SUM(CASE WHEN NULLIF(TRIM(m.title),'') IS NOT NULL AND NULLIF(TRIM(m.artist),'') IS NOT NULL AND NULLIF(TRIM(m.album),'') IS NOT NULL THEN 1 ELSE 0 END) complete_basic
              FROM music_metadata m JOIN media_files f ON f.id=m.file_id
              WHERE f.status='online' AND f.media_type='music' AND {exclusion_sql}""",
            exclusion_args
        ).fetchone()
        combinations = c.execute(
            f"""SELECT CASE
              WHEN NULLIF(TRIM(m.title),'') IS NULL AND NULLIF(TRIM(m.artist),'') IS NULL AND NULLIF(TRIM(m.album),'') IS NULL THEN '标题、艺术家、专辑均缺失'
              WHEN NULLIF(TRIM(m.title),'') IS NULL AND NULLIF(TRIM(m.artist),'') IS NULL THEN '标题和艺术家缺失'
              WHEN NULLIF(TRIM(m.title),'') IS NULL AND NULLIF(TRIM(m.album),'') IS NULL THEN '标题和专辑缺失'
              WHEN NULLIF(TRIM(m.artist),'') IS NULL AND NULLIF(TRIM(m.album),'') IS NULL THEN '艺术家和专辑缺失'
              WHEN NULLIF(TRIM(m.title),'') IS NULL THEN '仅标题缺失'
              WHEN NULLIF(TRIM(m.artist),'') IS NULL THEN '仅艺术家缺失'
              WHEN NULLIF(TRIM(m.album),'') IS NULL THEN '仅专辑缺失'
              ELSE '标题、艺术家、专辑完整' END label, COUNT(*) count
              FROM music_metadata m JOIN media_files f ON f.id=m.file_id
              WHERE f.status='online' AND f.media_type='music' AND {exclusion_sql}
              GROUP BY label ORDER BY count DESC""",
            exclusion_args
        ).fetchall()
        failed = c.execute(
            f"""SELECT COUNT(*) FROM metadata_failures mf
              JOIN media_files f ON f.id=mf.file_id
              LEFT JOIN music_metadata m ON m.file_id=f.id
              WHERE f.media_type='music' AND f.status='online'
                AND m.file_id IS NULL AND {exclusion_sql}""",
            exclusion_args
        ).fetchone()[0]
        result = {
            "total": total,
            "extracted": extracted,
            "not_extracted": max(0, total-extracted-failed),
            "failed": failed,
            "missing_basic": missing,
            "missing_title": no_title,
            "missing_artist": no_artist,
            "missing_album": no_album,
        }
        result.update({k: int(v or 0) for k, v in dict(field_counts).items()})
        result["combinations"] = [dict(r) for r in combinations]
        return result


@app.get("/api/metadata/items")
def metadata_items(q: str = "", limit: int = 100, offset: int = 0):
    limit = max(1, min(limit, 500)); offset = max(0, offset)
    exclusion_sql, exclusion_args = _metadata_exclusion_sql("f.path")
    sql = f"""SELECT f.path,f.filename,m.title,m.artist,m.album,m.album_artist,m.date,m.genre,
      m.track_number,m.disc_number,m.composer FROM music_metadata m JOIN media_files f ON f.id=m.file_id
      WHERE f.media_type='music' AND f.status='online' AND {exclusion_sql}"""
    args = list(exclusion_args)
    if q:
        sql += " AND (m.title LIKE ? OR m.artist LIKE ? OR m.album LIKE ? OR f.path LIKE ?)"
        args += [f"%{q}%"] * 4
    sql += " ORDER BY COALESCE(m.album_artist,m.artist,''),COALESCE(m.album,''),COALESCE(m.disc_number,''),COALESCE(m.track_number,'') LIMIT ? OFFSET ?"
    args += [limit, offset]
    with db() as c:
        return [dict(r) for r in c.execute(sql, args).fetchall()]


@app.get("/api/summary")
def summary():
    with db() as c:
        total = c.execute("SELECT COUNT(*) n,COALESCE(SUM(size_bytes),0) b FROM media_files WHERE status='online'").fetchone()
        by_type = [dict(r) for r in c.execute("SELECT media_type,COUNT(*) count,COALESCE(SUM(size_bytes),0) bytes FROM media_files WHERE status='online' GROUP BY media_type ORDER BY count DESC")]
        duplicates = c.execute("SELECT COUNT(*) FROM (SELECT sha256 FROM media_files WHERE sha256 IS NOT NULL AND status='online' GROUP BY sha256 HAVING COUNT(*)>1)").fetchone()[0]
        return {"files":total["n"],"bytes":total["b"],"by_type":by_type,"duplicate_groups":duplicates}


@app.get("/api/files")
def files(q: str = "", media_type: str = "", limit: int = 100, offset: int = 0):
    limit = max(1,min(limit,500)); offset=max(0,offset)
    sql = "SELECT path,filename,media_type,size_bytes,extension,status,sha256 FROM media_files WHERE status='online'"
    args=[]
    if q: sql += " AND (filename LIKE ? OR path LIKE ?)"; args += [f"%{q}%",f"%{q}%"]
    if media_type: sql += " AND media_type=?"; args.append(media_type)
    sql += " ORDER BY filename LIMIT ? OFFSET ?"; args += [limit,offset]
    with db() as c:
        rows=c.execute(sql,args).fetchall()
        return [dict(r) for r in rows]


@app.get("/api/duplicates")
def duplicates():
    with db() as c:
        rows=c.execute("SELECT sha256,COUNT(*) count,MIN(size_bytes) size_bytes,GROUP_CONCAT(path,'\n') paths FROM media_files WHERE sha256 IS NOT NULL AND status='online' GROUP BY sha256 HAVING COUNT(*)>1 ORDER BY count DESC LIMIT 500").fetchall()
        return [dict(r) for r in rows]


@app.get("/api/runs")
def runs(limit: int = 50):
    with db() as c:
        return [dict(r) for r in c.execute("SELECT * FROM scan_runs ORDER BY started_at DESC LIMIT ?", (max(1,min(limit,200)),))]


HTML = r'''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Media Manager</title><style>
:root{font-family:system-ui,"Microsoft YaHei",sans-serif;color:#20242b;background:#f5f6f8}body{margin:0}header{background:#202b3c;color:white;padding:18px 24px}main{max-width:1100px;margin:24px auto;padding:0 16px}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px}.card{background:white;border:1px solid #e3e6eb;border-radius:12px;padding:16px;margin-bottom:14px}.num{font-size:27px;font-weight:700}.muted{color:#697386;font-size:13px}button{border:0;border-radius:8px;padding:9px 13px;background:#245db4;color:white;cursor:pointer;margin:3px}button.secondary{background:#e9edf3;color:#263244}input,select{padding:10px;border:1px solid #cbd2dc;border-radius:8px;margin:4px;max-width:100%}table{width:100%;border-collapse:collapse;font-size:14px}td,th{text-align:left;border-bottom:1px solid #edf0f3;padding:10px 6px;word-break:break-all}.row{display:flex;flex-wrap:wrap;align-items:center;gap:5px}.pill{background:#edf2fa;border-radius:20px;padding:3px 9px;font-size:12px}.danger{color:#a12b2b}@media(max-width:600px){table{font-size:12px}}
</style></head><body><header><h2 style="margin:0">Media Manager</h2><div class="muted" style="color:#cbd5e1">媒体资产扫描、索引与 CUE 曲目建模 · 第一阶段</div></header><main>
<div class="grid"><div class="card"><div class="muted">已索引文件</div><div class="num" id="files">—</div></div><div class="card"><div class="muted">占用空间</div><div class="num" id="bytes">—</div></div><div class="card"><div class="muted">重复文件组</div><div class="num" id="dups">—</div></div><div class="card"><div class="muted">扫描源</div><div class="num" id="sourcesN">—</div></div></div>
<div class="card"><h3>添加扫描源</h3><div class="muted">只能添加容器已挂载根目录下的路径。请使用容器内路径，例如 /media/disk1/Music。</div><div class="row"><input id="name" placeholder="目录名称"><input id="path" style="min-width:280px;flex:1" placeholder="/media/disk1/Music"><select id="type"><option value="auto">自动识别</option><option value="music">音乐</option><option value="video">视频</option><option value="mixed">混合</option></select><button type="button" id="addSourceBtn" onclick="addSource()">添加</button></div><div id="roots" class="muted"></div></div>
<div class="card"><div class="row" style="justify-content:space-between"><h3>扫描源</h3><button type="button" onclick="scanAll()">扫描全部启用目录</button></div><div id="sources">加载中…</div></div>
<div class="card"><div class="row" style="justify-content:space-between"><h3>音乐标签分析</h3><div class="row"><button type="button" onclick="startMetadata()" id="metadataBtn">抽样提取20首</button><button type="button" class="secondary" onclick="retryMetadata()" id="metadataRetryBtn">重试失败文件</button><button type="button" class="secondary" onclick="pauseMetadata()" id="metadataPauseBtn" disabled>暂停</button><button type="button" class="secondary" onclick="resumeMetadata()" id="metadataResumeBtn" disabled>继续</button></div></div><div class="muted" id="metadataStatus">尚未提取标签。此操作只读取文件内嵌标签，不修改原始音乐文件。</div><div class="grid" style="margin-top:10px"><div><div class="muted">音乐文件</div><b id="metaTotal">—</b></div><div><div class="muted">已提取</div><b id="metaDone">—</b></div><div><div class="muted">缺少标题/艺术家/专辑</div><b id="metaMissing">—</b></div><div><div class="muted">读取错误</div><b id="metaErrors">—</b></div></div><div id="metaQuality" style="margin-top:12px"></div><div class="muted" id="metaCurrent" style="margin-top:8px;word-break:break-all"></div></div>
<div class="card"><div class="row" style="justify-content:space-between"><h3>CUE 曲目解析</h3><button type="button" onclick="startCue()" id="cueBtn">解析已索引 CUE</button></div><div class="muted" id="cueStatus">尚未解析 CUE。只读取 CUE 文本，不修改 CUE 或音频文件。</div><div class="grid" style="margin-top:10px"><div><div class="muted">CUE 文件</div><b id="cueFiles">—</b></div><div><div class="muted">已解析</div><b id="cueParsed">—</b></div><div><div class="muted">逻辑曲目</div><b id="cueTracks">—</b></div><div><div class="muted">已关联音频</div><b id="cueLinked">—</b></div><div><div class="muted">未关联</div><b id="cueUnresolved">—</b></div><div><div class="muted">解析错误</div><b id="cueErrors">—</b></div></div><div class="muted" id="cueCurrent" style="margin-top:8px;word-break:break-all"></div><div id="cueTrackList" style="margin-top:12px;overflow:auto"></div></div>
<div class="card"><div class="row" style="justify-content:space-between"><h3>文件清单</h3><div><input id="q" placeholder="搜索文件名或路径"><select id="filter"><option value="">全部类型</option><option value="music">音乐</option><option value="video">视频</option><option value="image">图片</option><option value="other">其他</option></select><button type="button" class="secondary" onclick="loadFiles()">搜索</button></div></div><div style="overflow:auto"><table><thead><tr><th>文件</th><th>类型</th><th>大小</th><th>状态</th></tr></thead><tbody id="fileRows"></tbody></table></div></div>
<div class="card"><h3>操作与安全说明</h3><p class="muted">扫描只读取文件，不移动、不重命名、不修改标签。默认扫描不计算完整 SHA256；确认初次扫描结果后，可单独启动哈希计算。扫描源离线或扫描出现错误时，不会把未发现的文件直接标记为删除。</p><button type="button" class="secondary" onclick="hashMissing()">计算缺失 SHA256</button><button type="button" class="secondary" onclick="loadAll()">刷新数据</button><span id="msg" class="muted"></span></div>
</main><script>
const $=id=>document.getElementById(id);const fmt=n=>{n=Number(n||0);let u=['B','KB','MB','GB','TB'],i=0;while(n>=1024&&i<u.length-1){n/=1024;i++}return n.toFixed(i?2:0)+' '+u[i]};
async function api(url,opt){let r=await fetch(url,opt);let d=await r.json();if(!r.ok)throw Error(d.detail||r.statusText);return d}
async function refresh(){let s=await api('/api/summary');$('files').textContent=s.files.toLocaleString();$('bytes').textContent=fmt(s.bytes);$('dups').textContent=s.duplicate_groups;$('sourcesN').textContent=(await api('/api/sources')).length}
async function loadRoots(){let d=await api('/api/roots');$('roots').textContent='可用扫描根目录：'+d.roots.join('；')}
async function loadSources(){
 let [a,runs]=await Promise.all([api('/api/sources'),api('/api/runs?limit=100')]);
 let latest={};for(let r of runs){if(!latest[r.source_id])latest[r.source_id]=r}
 $('sources').innerHTML=a.length?a.map(s=>{
  let r=latest[s.id],st=s.last_status||'never',running=st==='running'||st==='queued';
  let detail='';
  if(st==='running')detail=`扫描中 · 已处理 ${r?.files_seen||0} 个文件 · 错误 ${r?.errors||0}${r?.message?' · 当前：'+esc(r.message):''}`;
  else if(st==='queued')detail='等待扫描';
  else if(st==='completed')detail=`扫描完成 · ${r?.files_seen??s.file_count} 个文件 · ${r?.message?esc(r.message):''}`;
  else if(st==='completed_with_errors')detail=`扫描完成，但有错误 · 已处理 ${r?.files_seen||0} 个文件 · 错误 ${r?.errors||0}`;
  else if(st==='failed')detail=`扫描失败 · ${r?.message?esc(r.message):'请检查日志'}`;
  else if(st==='offline')detail='目录不可访问';
  else detail='尚未扫描';
  return `<div class="card"><b>${esc(s.name)}</b> <span class="pill">${s.media_type}</span> <span class="pill">${st==='running'?'扫描中':st==='queued'?'排队中':st==='completed'?'已完成':st==='completed_with_errors'?'完成但有错误':st==='failed'?'失败':st==='offline'?'离线':'未扫描'}</span><div class="muted">${esc(s.path)}</div><div class="muted">文件 ${s.file_count} · ${fmt(s.total_bytes)} · 上次扫描 ${s.last_scan_at||'尚未扫描'}</div><div class="muted">${detail}</div><button type="button" ${running?'disabled':''} onclick="scan('${s.id}')">扫描</button><button type="button" class="secondary" onclick="toggle('${s.id}',${s.enabled?0:1})">${s.enabled?'暂停':'启用'}</button><button type="button" class="secondary" onclick="removeSource('${s.id}')">移除配置</button></div>`;
 }).join(''):'尚未添加扫描源';
}
function esc(s){return String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function addSource(){try{await api('/api/sources',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:$('name').value||$('path').value.split('/').pop(),path:$('path').value,media_type:$('type').value})});$('msg').textContent='已添加';$('name').value='';$('path').value='';await loadAll()}catch(e){alert(e.message)}}
async function scan(id){try{await api(`/api/sources/${id}/scan`,{method:'POST'});$('msg').textContent='扫描任务已提交';setTimeout(loadAll,1500)}catch(e){alert(e.message)}}
async function scanAll(){try{let d=await api('/api/scan-all',{method:'POST'});$('msg').textContent=`已提交 ${d.sources_queued} 个扫描任务`;setTimeout(loadAll,1500)}catch(e){alert(e.message)}}
async function toggle(id,v){await api(`/api/sources/${id}`,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled:!!v})});loadAll()}
async function removeSource(id){if(!confirm('仅移除扫描源配置，保留已有索引记录。确定？'))return;await api(`/api/sources/${id}`,{method:'DELETE'});loadAll()}
async function loadFiles(){let a=await api(`/api/files?q=${encodeURIComponent($('q').value)}&media_type=${$('filter').value}&limit=150`);$('fileRows').innerHTML=a.map(f=>`<tr><td>${esc(f.filename)}<div class="muted">${esc(f.path)}</div></td><td>${f.media_type}</td><td>${fmt(f.size_bytes)}</td><td>${f.status}</td></tr>`).join('')}
async function hashMissing(){if(!confirm('SHA256 会读取全部尚未计算哈希的文件，可能耗时较长。继续？'))return;await api('/api/hash-missing',{method:'POST'});$('msg').textContent='哈希计算任务已提交'}
async function loadCue(){
 let [st,sm,tracks]=await Promise.all([api('/api/cue/status'),api('/api/cue/summary'),api('/api/cue/tracks?limit=30')]);
 $('cueFiles').textContent=sm.cue_files.toLocaleString();$('cueParsed').textContent=sm.parsed_files.toLocaleString();
 $('cueTracks').textContent=sm.tracks.toLocaleString();$('cueLinked').textContent=sm.linked_tracks.toLocaleString();
 $('cueUnresolved').textContent=sm.unresolved_tracks.toLocaleString();$('cueErrors').textContent=sm.parse_errors.toLocaleString();
 let running=st.status==='running';$('cueBtn').disabled=running;
 $('cueStatus').textContent=running?`解析中：${st.processed||0}/${st.total||0} · 成功 ${st.parsed||0} · 警告 ${st.warnings||0} · 未关联 ${st.unresolved_tracks||0} · 错误 ${st.errors||0}`:(st.message||'尚未解析 CUE');
 $('cueCurrent').textContent=running&&st.current_path?'当前文件：'+st.current_path:'';
 $('cueTrackList').innerHTML=tracks.length?`<h4 style="margin:8px 0">已解析曲目（前30首）</h4><table><thead><tr><th>专辑 / 曲目</th><th>表演者</th><th>音频文件</th><th>时长</th><th>关联状态</th></tr></thead><tbody>${tracks.map(t=>{let sec=t.duration_frames==null?null:Math.floor(t.duration_frames/75);let dur=sec==null?'—':`${Math.floor(sec/60)}:${String(sec%60).padStart(2,'0')}`;return `<tr><td>${esc(t.album_title||'未命名专辑')}<div class="muted">${String(t.track_number).padStart(2,'0')}. ${esc(t.title||'未命名曲目')}</div></td><td>${esc(t.performer||t.album_performer||'—')}</td><td>${esc(t.audio_path||t.file_reference||'—')}</td><td>${dur}</td><td>${t.current_link_status==='linked'?'已关联':'未关联'}</td></tr>`}).join('')}</tbody></table>`:'<div class="muted">尚无已解析曲目。</div>';
}
async function startCue(){
 if(!confirm('解析所有已索引的在线 CUE 文件。只读取 CUE，不修改任何原始文件；已有成功解析结果在本次解析失败时会保留。确定开始吗？'))return;
 try{let d=await api('/api/cue/start',{method:'POST'});$('cueStatus').textContent=d.message;setTimeout(loadCue,1000)}catch(e){alert(e.message)}
}
async function loadMetadata(){
 let [st,sm]=await Promise.all([api('/api/metadata/status'),api('/api/metadata/summary')]);
 $('metaTotal').textContent=sm.total.toLocaleString();$('metaDone').textContent=sm.extracted.toLocaleString();
 $('metaMissing').textContent=sm.missing_basic.toLocaleString();$('metaErrors').textContent=`${st.errors??0} / ${sm.failed??0}`;
 const fields=[['标题',sm.missing_title],['艺术家',sm.missing_artist],['专辑',sm.missing_album],['专辑艺术家',sm.missing_album_artist],['作曲家',sm.missing_composer],['流派',sm.missing_genre],['年份/日期',sm.missing_date],['音轨号',sm.missing_track_number],['碟片号',sm.missing_disc_number]];
 const combos=(sm.combinations||[]).map(x=>`<tr><td>${esc(x.label)}</td><td style="text-align:right">${Number(x.count).toLocaleString()}</td></tr>`).join('');
 $('metaQuality').innerHTML=`<h4 style="margin:8px 0">基础标签完整度（按已成功提取 ${sm.extracted.toLocaleString()} 个统计）</h4><div class="muted">三项完整：${(sm.complete_basic||0).toLocaleString()} · 至少缺一项：${sm.missing_basic.toLocaleString()} · 尚未提取：${sm.not_extracted.toLocaleString()}</div><div style="overflow:auto"><table><thead><tr><th>字段</th><th style="text-align:right">缺失数量</th></tr></thead><tbody>${fields.map(x=>`<tr><td>缺少${x[0]}</td><td style="text-align:right">${Number(x[1]||0).toLocaleString()}</td></tr>`).join('')}</tbody></table></div><h4 style="margin:12px 0 6px">标题 / 艺术家 / 专辑缺失组合</h4><div style="overflow:auto"><table><thead><tr><th>组合</th><th style="text-align:right">文件数</th></tr></thead><tbody>${combos}</tbody></table></div>`;
 let running=['running','paused'].includes(st.status);$('metadataBtn').disabled=running;$('metadataPauseBtn').disabled=st.status!=='running';$('metadataResumeBtn').disabled=st.status!=='paused';$('metadataRetryBtn').disabled=running||(sm.failed||0)===0;$('metadataRetryBtn').textContent=`重试失败文件（${sm.failed||0}）`;
 $('metadataStatus').textContent=running?`提取中：${st.processed||0}/${st.total||0} · 成功 ${st.extracted||0} · 基础标签缺失 ${st.missing_basic||0} · 错误 ${st.errors||0}`:(st.message||'尚未提取标签');
 $('metaCurrent').textContent=running&&st.current_path?'当前文件：'+st.current_path:'';
}
async function startMetadata() {
    if (!confirm(
        '本次从尚未提取标签的音乐中抽取最多20首。' +
        '只读取内嵌标签，不修改原始音乐文件。确定开始吗？'
    )) return;

    try {
        const d = await api('/api/metadata/start', {
            method: 'POST'
        });

        $('metadataStatus').textContent = d.message;
        await loadMetadata();
    } catch (e) {
        alert(e.message);
    }
}
async function pauseMetadata() {
    try { const d=await api('/api/metadata/pause',{method:'POST'}); $('metadataStatus').textContent=d.message; await loadMetadata(); }
    catch(e) { alert(e.message); }
}
async function resumeMetadata() {
    try { const d=await api('/api/metadata/resume',{method:'POST'}); $('metadataStatus').textContent=d.message; await loadMetadata(); }
    catch(e) { alert(e.message); }
}
async function retryMetadata() {
    const failed = Number((await api('/api/metadata/summary')).failed || 0);
    if (!failed) { alert('当前没有可重试的失败文件。'); return; }
    if (!confirm(`将按失败时间顺序重试最多20个文件，失败记录保留，成功后才清除。继续吗？`)) return;
    try {
        const d = await api('/api/metadata/retry-failed', { method: 'POST' });
        $('metadataStatus').textContent = d.message;
        await loadMetadata();
    } catch (e) { alert(e.message); }
}
async function loadAll(){await Promise.all([refresh(),loadSources(),loadFiles(),loadMetadata(),loadCue()])}
let polling=false;
async function pollAll(){if(polling)return;polling=true;try{await Promise.allSettled([refresh(),loadSources(),loadMetadata(),loadCue()])}finally{polling=false}}
loadRoots();loadAll().catch(e=>{$('msg').textContent='加载失败：'+e.message});setInterval(pollAll,5000);
</script></body></html>'''
