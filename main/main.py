import hashlib
import json
import os
import sqlite3
import subprocess
import threading
import time
import uuid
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
IMAGE_EXT = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tif", ".tiff"}

app = FastAPI(title="Media Manager", version="0.1.0")
scan_lock = threading.Lock()
metadata_lock = threading.Lock()


def db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db():
    with db() as c:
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
        CREATE INDEX IF NOT EXISTS idx_music_artist ON music_metadata(artist);
        CREATE INDEX IF NOT EXISTS idx_music_album ON music_metadata(album);
        """)
        cols = {r[1] for r in c.execute("PRAGMA table_info(scan_sources)")}
        if "removed" not in cols:
            c.execute("ALTER TABLE scan_sources ADD COLUMN removed INTEGER NOT NULL DEFAULT 0")


@app.on_event("startup")
def startup():
    init_db()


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


def ffprobe(path: Path) -> dict:
    try:
        result = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries",
             "format=duration,bit_rate:stream=codec_name,codec_type,sample_rate,channels,width,height",
             "-of", "json", str(path)], capture_output=True, text=True, timeout=20
        )
        if result.returncode != 0: return {}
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
        return {}


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def update_source_stats(c, source_id):
    row = c.execute("SELECT COUNT(*) n, COALESCE(SUM(size_bytes),0) b FROM media_files WHERE source_id=? AND status='online'", (source_id,)).fetchone()
    c.execute("UPDATE scan_sources SET file_count=?, total_bytes=? WHERE id=?", (row["n"], row["b"], source_id))


def run_scan(source_id: str, calculate_hash: bool = False):
    if not scan_lock.acquire(blocking=False):
        with db() as c:
            c.execute("UPDATE scan_sources SET last_status='queued' WHERE id=?", (source_id,))
        return
    run_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc).isoformat()
    seen = 0
    errors = 0
    last_progress_at = time.monotonic()
    current_file = "准备扫描"
    try:
        with db() as c:
            src = c.execute("SELECT * FROM scan_sources WHERE id=?", (source_id,)).fetchone()
            if not src: return
            root = Path(src["path"])
            if not root.exists() or not root.is_dir():
                c.execute("UPDATE scan_sources SET last_status='offline' WHERE id=?", (source_id,))
                c.execute("INSERT INTO scan_runs(id,source_id,started_at,finished_at,status,message) VALUES(?,?,?,?,?,?)",
                          (run_id, source_id, started, datetime.now(timezone.utc).isoformat(), "offline", "目录不存在或不可访问；保留原有索引"))
                return
            c.execute("INSERT INTO scan_runs(id,source_id,started_at,status,message) VALUES(?,?,?,?,?)",
                      (run_id, source_id, started, "running", current_file))
            c.execute("UPDATE scan_sources SET last_status='running' WHERE id=?", (source_id,))
            c.execute("UPDATE media_files SET status='not_seen' WHERE source_id=?", (source_id,))
            c.commit()

        for current, dirs, files in os.walk(root, followlinks=False):
            dirs[:] = [d for d in dirs if not (Path(current) / d).is_symlink()]
            for filename in files:
                p = Path(current) / filename
                try:
                    if p.is_symlink() or not p.is_file():
                        continue
                    st = p.stat()
                    typ = classify(p)
                    ext = p.suffix.lower()
                    rel = str(p.relative_to(root))
                    meta = ffprobe(p) if typ in ("music", "video") else {}
                    digest = sha256_file(p) if calculate_hash else None
                    now = datetime.now(timezone.utc).isoformat()
                    with db() as c:
                        old = c.execute("SELECT id, size_bytes, mtime, sha256 FROM media_files WHERE path=?", (str(p),)).fetchone()
                        # Preserve hash when file is unchanged; calculate only when requested or file changed.
                        if old and not digest and old["size_bytes"] == st.st_size and old["mtime"] == st.st_mtime:
                            digest = old["sha256"]
                        c.execute("""INSERT INTO media_files
                          (source_id,path,relative_path,filename,extension,media_type,size_bytes,mtime,duration,codec,sample_rate,channels,width,height,bitrate,sha256,status,first_seen_at,last_seen_at,last_scanned_at)
                          VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                          ON CONFLICT(path) DO UPDATE SET source_id=excluded.source_id,relative_path=excluded.relative_path,
                          filename=excluded.filename,extension=excluded.extension,media_type=excluded.media_type,
                          size_bytes=excluded.size_bytes,mtime=excluded.mtime,duration=excluded.duration,codec=excluded.codec,
                          sample_rate=excluded.sample_rate,channels=excluded.channels,width=excluded.width,height=excluded.height,
                          bitrate=excluded.bitrate,sha256=COALESCE(excluded.sha256,media_files.sha256),status='online',
                          last_seen_at=excluded.last_seen_at,last_scanned_at=excluded.last_scanned_at""",
                          (source_id,str(p),rel,filename,ext,typ,st.st_size,st.st_mtime,meta.get("duration"),meta.get("codec"),meta.get("sample_rate"),meta.get("channels"),meta.get("width"),meta.get("height"),meta.get("bitrate"),digest,"online",now,now,now))
                        c.commit()
                    seen += 1
                except (PermissionError, OSError):
                    errors += 1
                except Exception:
                    errors += 1

                # Persist lightweight progress periodically so the UI can show live activity.
                now_mono = time.monotonic()
                if (seen + errors) % 20 == 0 or now_mono - last_progress_at >= 2:
                    current_file = str(p.relative_to(root))[:900]
                    with db() as c:
                        c.execute("UPDATE scan_runs SET files_seen=?,errors=?,message=? WHERE id=?",
                                  (seen, errors, current_file, run_id))
                    last_progress_at = now_mono

        finished = datetime.now(timezone.utc).isoformat()
        with db() as c:
            # Only a completed traversal marks unseen files as missing. A scan with errors does not delete records;
            # it marks them as uncertain instead.
            final_status = "completed_with_errors" if errors else "completed"
            if errors:
                c.execute("UPDATE media_files SET status='uncertain' WHERE source_id=? AND status='not_seen'", (source_id,))
            else:
                c.execute("UPDATE media_files SET status='missing' WHERE source_id=? AND status='not_seen'", (source_id,))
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
    if scan_lock.locked():
        raise HTTPException(409, "当前已有扫描任务运行，请稍后再提交")
    with db() as c:
        src = c.execute("SELECT * FROM scan_sources WHERE id=?", (source_id,)).fetchone()
        if not src or src["removed"]: raise HTTPException(404, "扫描源不存在")
        if not src["enabled"]: raise HTTPException(409, "扫描源已暂停")
    background.add_task(run_scan, source_id, calculate_hash)
    return {"accepted": True, "message": "扫描任务已提交", "calculate_hash": calculate_hash}


@app.post("/api/scan-all")
def scan_all(background: BackgroundTasks):
    if scan_lock.locked():
        raise HTTPException(409, "当前已有扫描任务运行，请稍后再提交")
    with db() as c:
        ids = [r[0] for r in c.execute("SELECT id FROM scan_sources WHERE enabled=1 AND removed=0")]
    background.add_task(run_scan_all, ids)
    return {"accepted": True, "sources_queued": len(ids)}


def run_scan_all(source_ids):
    if source_ids:
        with db() as c:
            c.executemany("UPDATE scan_sources SET last_status='queued' WHERE id=? AND enabled=1 AND removed=0",
                          [(sid,) for sid in source_ids])
    for sid in source_ids:
        run_scan(sid, False)


@app.post("/api/hash-missing")
def hash_missing(background: BackgroundTasks):
    background.add_task(run_hash_missing)
    return {"accepted": True, "message": "哈希计算任务已提交"}


def run_hash_missing():
    with db() as c:
        rows = c.execute("SELECT id,path FROM media_files WHERE sha256 IS NULL AND status='online'").fetchall()
    for row in rows:
        try:
            digest = sha256_file(Path(row["path"]))
            with db() as c: c.execute("UPDATE media_files SET sha256=? WHERE id=?", (digest,row["id"]))
        except Exception:
            continue


def _tag_text(tags, keys):
    """Return the first non-empty tag value as plain text."""
    for key in keys:
        value = tags.get(key)
        if value is None:
            continue
        if isinstance(value, (list, tuple)):
            value = " / ".join(str(x) for x in value if str(x).strip())
        else:
            value = str(value)
        value = value.strip()
        if value:
            return value[:2000]
    return None


def _extract_music_tags(path):
    # Mutagen reads embedded tags only; it never writes to the media file.
    from mutagen import File as MutagenFile
    audio = MutagenFile(str(path), easy=True)
    if audio is None:
        return None
    tags = audio.tags or {}
    raw = {}
    for key in tags.keys():
        value = tags.get(key)
        if isinstance(value, (list, tuple)):
            raw[str(key)] = [str(x)[:2000] for x in value[:20]]
        else:
            raw[str(key)] = str(value)[:2000]
    return {
        "title": _tag_text(tags, ["title"]),
        "artist": _tag_text(tags, ["artist"]),
        "album": _tag_text(tags, ["album"]),
        "album_artist": _tag_text(tags, ["albumartist", "album artist", "album_artist"]),
        "date": _tag_text(tags, ["date", "originaldate", "year"]),
        "genre": _tag_text(tags, ["genre"]),
        "track_number": _tag_text(tags, ["tracknumber", "track"]),
        "disc_number": _tag_text(tags, ["discnumber", "disc"]),
        "composer": _tag_text(tags, ["composer"]),
        "comment": _tag_text(tags, ["comment", "description"]),
        "raw_json": json.dumps(raw, ensure_ascii=False),
    }


def run_metadata_scan():
    if not metadata_lock.acquire(blocking=False):
        return
    job_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc).isoformat()
    processed = extracted = missing_basic = errors = 0
    last_update = time.monotonic()
    current_path = "准备读取音乐标签"
    try:
        with db() as c:
            rows = c.execute("SELECT id,path FROM media_files WHERE media_type='music' AND status='online' ORDER BY id").fetchall()
            total = len(rows)
            c.execute("INSERT INTO metadata_jobs(id,started_at,status,total,current_path,message) VALUES(?,?,?,?,?,?)",
                      (job_id, started, "running", total, current_path, "只读提取内嵌音乐标签"))
        for row in rows:
            path = Path(row["path"])
            current_path = str(path)
            try:
                if not path.is_file():
                    raise FileNotFoundError("文件不存在或不可访问")
                tags = _extract_music_tags(path)
                if tags is None:
                    tags = {k: None for k in ("title", "artist", "album", "album_artist", "date", "genre", "track_number", "disc_number", "composer", "comment")}
                    tags["raw_json"] = "{}"
                if not tags.get("title") or not tags.get("artist") or not tags.get("album"):
                    missing_basic += 1
                with db() as c:
                    c.execute("""INSERT INTO music_metadata
                      (file_id,title,artist,album,album_artist,date,genre,track_number,disc_number,composer,comment,raw_json,extracted_at)
                      VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                      ON CONFLICT(file_id) DO UPDATE SET title=excluded.title,artist=excluded.artist,
                      album=excluded.album,album_artist=excluded.album_artist,date=excluded.date,genre=excluded.genre,
                      track_number=excluded.track_number,disc_number=excluded.disc_number,composer=excluded.composer,
                      comment=excluded.comment,raw_json=excluded.raw_json,extracted_at=excluded.extracted_at""",
                      (row["id"], tags.get("title"), tags.get("artist"), tags.get("album"), tags.get("album_artist"),
                       tags.get("date"), tags.get("genre"), tags.get("track_number"), tags.get("disc_number"),
                       tags.get("composer"), tags.get("comment"), tags.get("raw_json", "{}"),
                       datetime.now(timezone.utc).isoformat()))
                extracted += 1
            except Exception:
                errors += 1
            processed += 1
            now_mono = time.monotonic()
            if processed % 25 == 0 or now_mono - last_update >= 2 or processed == total:
                with db() as c:
                    c.execute("UPDATE metadata_jobs SET processed=?,extracted=?,missing_basic=?,errors=?,current_path=? WHERE id=?",
                              (processed, extracted, missing_basic, errors, current_path[:1500], job_id))
                last_update = now_mono
        finished = datetime.now(timezone.utc).isoformat()
        status = "completed_with_errors" if errors else "completed"
        message = f"标签读取完成：处理 {processed} 个，成功 {extracted} 个，基础标签缺失 {missing_basic} 个，错误 {errors} 个"
        with db() as c:
            c.execute("UPDATE metadata_jobs SET finished_at=?,status=?,processed=?,extracted=?,missing_basic=?,errors=?,current_path=NULL,message=? WHERE id=?",
                      (finished, status, processed, extracted, missing_basic, errors, message, job_id))
    except Exception as e:
        with db() as c:
            c.execute("UPDATE metadata_jobs SET finished_at=?,status='failed',processed=?,extracted=?,missing_basic=?,errors=?,current_path=NULL,message=? WHERE id=?",
                      (datetime.now(timezone.utc).isoformat(), processed, extracted, missing_basic, errors, str(e)[:1000], job_id))
    finally:
        metadata_lock.release()


@app.post("/api/metadata/start")
def metadata_start(background: BackgroundTasks):
    if metadata_lock.locked():
        raise HTTPException(409, "音乐标签提取任务已经在运行")
    try:
        import mutagen  # noqa: F401
    except ImportError:
        raise HTTPException(503, "缺少 Mutagen 依赖，请在 requirements.txt 添加 mutagen==1.47.0 后重新构建")
    with db() as c:
        existing = c.execute("SELECT status FROM metadata_jobs ORDER BY started_at DESC LIMIT 1").fetchone()
        if existing and existing["status"] == "running":
            raise HTTPException(409, "音乐标签提取任务已经在运行")
        count = c.execute("SELECT COUNT(*) FROM media_files WHERE media_type='music' AND status='online'").fetchone()[0]
        if count == 0:
            raise HTTPException(400, "当前没有已索引的在线音乐文件")
    background.add_task(run_metadata_scan)
    return {"accepted": True, "total": count, "message": "音乐标签提取任务已提交"}


@app.get("/api/metadata/status")
def metadata_status():
    with db() as c:
        row = c.execute("SELECT * FROM metadata_jobs ORDER BY started_at DESC LIMIT 1").fetchone()
        return dict(row) if row else {"status": "never", "message": "尚未提取音乐标签"}


@app.get("/api/metadata/summary")
def metadata_summary():
    with db() as c:
        total = c.execute("SELECT COUNT(*) FROM media_files WHERE media_type='music' AND status='online'").fetchone()[0]
        extracted = c.execute("SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id WHERE f.media_type='music' AND f.status='online'").fetchone()[0]
        missing = c.execute("""SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id
          WHERE f.media_type='music' AND f.status='online' AND (m.title IS NULL OR m.artist IS NULL OR m.album IS NULL)""").fetchone()[0]
        no_title = c.execute("SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id WHERE f.status='online' AND f.media_type='music' AND m.title IS NULL").fetchone()[0]
        no_artist = c.execute("SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id WHERE f.status='online' AND f.media_type='music' AND m.artist IS NULL").fetchone()[0]
        no_album = c.execute("SELECT COUNT(*) FROM music_metadata m JOIN media_files f ON f.id=m.file_id WHERE f.status='online' AND f.media_type='music' AND m.album IS NULL").fetchone()[0]
        # Empty strings are treated as missing as well as NULL.
        field_counts = c.execute("""SELECT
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
          WHERE f.status='online' AND f.media_type='music'""").fetchone()
        combinations = c.execute("""SELECT CASE
          WHEN NULLIF(TRIM(m.title),'') IS NULL AND NULLIF(TRIM(m.artist),'') IS NULL AND NULLIF(TRIM(m.album),'') IS NULL THEN '标题、艺术家、专辑均缺失'
          WHEN NULLIF(TRIM(m.title),'') IS NULL AND NULLIF(TRIM(m.artist),'') IS NULL THEN '标题和艺术家缺失'
          WHEN NULLIF(TRIM(m.title),'') IS NULL AND NULLIF(TRIM(m.album),'') IS NULL THEN '标题和专辑缺失'
          WHEN NULLIF(TRIM(m.artist),'') IS NULL AND NULLIF(TRIM(m.album),'') IS NULL THEN '艺术家和专辑缺失'
          WHEN NULLIF(TRIM(m.title),'') IS NULL THEN '仅标题缺失'
          WHEN NULLIF(TRIM(m.artist),'') IS NULL THEN '仅艺术家缺失'
          WHEN NULLIF(TRIM(m.album),'') IS NULL THEN '仅专辑缺失'
          ELSE '标题、艺术家、专辑完整' END label, COUNT(*) count
          FROM music_metadata m JOIN media_files f ON f.id=m.file_id
          WHERE f.status='online' AND f.media_type='music'
          GROUP BY label ORDER BY count DESC""").fetchall()
        result = {"total": total, "extracted": extracted, "not_extracted": max(0, total-extracted),
                  "missing_basic": missing, "missing_title": no_title, "missing_artist": no_artist, "missing_album": no_album}
        result.update({k: int(v or 0) for k, v in dict(field_counts).items()})
        result["combinations"] = [dict(r) for r in combinations]
        return result


@app.get("/api/metadata/items")
def metadata_items(q: str = "", limit: int = 100, offset: int = 0):
    limit = max(1, min(limit, 500)); offset = max(0, offset)
    sql = """SELECT f.path,f.filename,m.title,m.artist,m.album,m.album_artist,m.date,m.genre,
      m.track_number,m.disc_number,m.composer FROM music_metadata m JOIN media_files f ON f.id=m.file_id
      WHERE f.media_type='music' AND f.status='online'"""
    args = []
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
</style></head><body><header><h2 style="margin:0">Media Manager</h2><div class="muted" style="color:#cbd5e1">媒体资产扫描与索引 · 第一阶段</div></header><main>
<div class="grid"><div class="card"><div class="muted">已索引文件</div><div class="num" id="files">—</div></div><div class="card"><div class="muted">占用空间</div><div class="num" id="bytes">—</div></div><div class="card"><div class="muted">重复文件组</div><div class="num" id="dups">—</div></div><div class="card"><div class="muted">扫描源</div><div class="num" id="sourcesN">—</div></div></div>
<div class="card"><h3>添加扫描源</h3><div class="muted">只能添加容器已挂载根目录下的路径。请使用容器内路径，例如 /media/disk1/Music。</div><div class="row"><input id="name" placeholder="目录名称"><input id="path" style="min-width:280px;flex:1" placeholder="/media/disk1/Music"><select id="type"><option value="auto">自动识别</option><option value="music">音乐</option><option value="video">视频</option><option value="mixed">混合</option></select><button type="button" id="addSourceBtn" onclick="addSource()">添加</button></div><div id="roots" class="muted"></div></div>
<div class="card"><div class="row" style="justify-content:space-between"><h3>扫描源</h3><button type="button" onclick="scanAll()">扫描全部启用目录</button></div><div id="sources">加载中…</div></div>
<div class="card"><div class="row" style="justify-content:space-between"><h3>音乐标签分析</h3><button type="button" onclick="startMetadata()" id="metadataBtn">开始只读提取标签</button></div><div class="muted" id="metadataStatus">尚未提取标签。此操作只读取文件内嵌标签，不修改原始音乐文件。</div><div class="grid" style="margin-top:10px"><div><div class="muted">音乐文件</div><b id="metaTotal">—</b></div><div><div class="muted">已提取</div><b id="metaDone">—</b></div><div><div class="muted">缺少标题/艺术家/专辑</div><b id="metaMissing">—</b></div><div><div class="muted">读取错误</div><b id="metaErrors">—</b></div></div><div id="metaQuality" style="margin-top:12px"></div><div class="muted" id="metaCurrent" style="margin-top:8px;word-break:break-all"></div></div>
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
async function loadMetadata(){
 let [st,sm]=await Promise.all([api('/api/metadata/status'),api('/api/metadata/summary')]);
 $('metaTotal').textContent=sm.total.toLocaleString();$('metaDone').textContent=sm.extracted.toLocaleString();
 $('metaMissing').textContent=sm.missing_basic.toLocaleString();$('metaErrors').textContent=st.errors??0;
 const fields=[['标题',sm.missing_title],['艺术家',sm.missing_artist],['专辑',sm.missing_album],['专辑艺术家',sm.missing_album_artist],['作曲家',sm.missing_composer],['流派',sm.missing_genre],['年份/日期',sm.missing_date],['音轨号',sm.missing_track_number],['碟片号',sm.missing_disc_number]];
 const combos=(sm.combinations||[]).map(x=>`<tr><td>${esc(x.label)}</td><td style="text-align:right">${Number(x.count).toLocaleString()}</td></tr>`).join('');
 $('metaQuality').innerHTML=`<h4 style="margin:8px 0">基础标签完整度（按已成功提取 ${sm.extracted.toLocaleString()} 个统计）</h4><div class="muted">三项完整：${(sm.complete_basic||0).toLocaleString()} · 至少缺一项：${sm.missing_basic.toLocaleString()} · 尚未提取：${sm.not_extracted.toLocaleString()}</div><div style="overflow:auto"><table><thead><tr><th>字段</th><th style="text-align:right">缺失数量</th></tr></thead><tbody>${fields.map(x=>`<tr><td>缺少${x[0]}</td><td style="text-align:right">${Number(x[1]||0).toLocaleString()}</td></tr>`).join('')}</tbody></table></div><h4 style="margin:12px 0 6px">标题 / 艺术家 / 专辑缺失组合</h4><div style="overflow:auto"><table><thead><tr><th>组合</th><th style="text-align:right">文件数</th></tr></thead><tbody>${combos}</tbody></table></div>`;
 let running=st.status==='running';$('metadataBtn').disabled=running;
 $('metadataStatus').textContent=running?`提取中：${st.processed||0}/${st.total||0} · 成功 ${st.extracted||0} · 基础标签缺失 ${st.missing_basic||0} · 错误 ${st.errors||0}`:(st.message||'尚未提取标签');
 $('metaCurrent').textContent=running&&st.current_path?'当前文件：'+st.current_path:'';
}
async function startMetadata(){if(!confirm('将只读提取全部已索引音乐文件的内嵌标签，并保存到数据库。不会修改音乐文件。开始吗？'))return;try{let d=await api('/api/metadata/start',{method:'POST'});$('metadataStatus').textContent=d.message;await loadMetadata()}catch(e){alert(e.message)}}
async function loadAll(){await Promise.all([refresh(),loadSources(),loadFiles(),loadMetadata()])}
loadRoots();loadAll();setInterval(()=>{refresh();loadSources();loadMetadata()},2500);
</script></body></html>'''
