#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import os
import ipaddress
import cache_store
import signal
from workers import workers
from cachetools import TTLCache
import sys
import time
import atexit
import logging
import queue
import socket
import sqlite3
import threading
import datetime as dt
from collections import deque
from functools import partial
from optparse import OptionParser
from typing import List, Optional

import requests
import libtorrent as lt

from delivery import Delivery, RegionClient
from discovery import NodePool
from management import CommandDispatcher, LiveHandles, ManagementService, start_management_server
from sniff_scheduler import (
    Admission,
    CandidateState,
    Diagnostics,
    SniffScheduler,
    SniffSchedulerConfig,
    config_from_environment,
)

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    String,
    create_engine,
    select
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
    Session
)


logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

global SESSION
global OPTIONS
global TORRENTS
global LIVE_HANDLES
global TRACKERS
global CONSOLE
global ALIVE
global ALERTS_LOG
global ENGINE
global REMOTE_STORAGE_ENDPOINT

ENGINE = None
REMOTE_STORAGE_ENDPOINT = None
_HTTP_SESSION = None  # lazily initialized requests.Session for connection reuse
METADATA_QUEUE = None
MANAGEMENT_DISPATCHER = None
MANAGEMENT_SERVER = None
LIVE_HANDLES = None
SNIFF_SCHEDULER = None

# Module-level counter tracking pending management-origin add_torrent calls
# per info_hash. When management API calls add_torrent, we increment the
# counter for that hash. When the corresponding add_torrent_alert arrives,
# we decrement. If the counter is > 0 at alert time, the alert is for a
# management add (not a stale scheduler alert).
#
# This correctly handles:
# - Multiple management adds for the same hash (counter tracks all of them)
# - Old scheduler alerts arriving before the management alert (counter not
#   yet incremented, so treated as scheduler alert)
# - Management alert arriving after old scheduler alert (counter was
#   incremented by the management call, so treated as management add)
# - Failure cleanup: if add_torrent raises, we decrement the counter in
#   a finally block so the marker doesn't leak
#
# Bounded by the number of distinct hashes management API has added,
# which is naturally bounded by management API rate and MAX_TORRENTS.
MANAGEMENT_ORIGIN_ADDS: dict = {}  # info_hash -> pending count

# Bounded collection of (handle, info_hash, attempts) tuples for handles
# whose removal failed. _drive_sniff_scheduler retries these on each
# alert-loop iteration. The deque is bounded by MAX_LATE_HANDLE_RETRIES
# to prevent unbounded memory growth under sustained removal failures.
# When full, the oldest entry is dropped (accepting that its handle may
# remain unremoved). This trades perfect cleanup for bounded memory.
LATE_HANDLE_REMOVAL_RETRIES: deque = deque(maxlen=64)
MAX_LATE_HANDLE_RETRIES = 64


def env_int(name, default):
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer") from exc


def env_float(name, default):
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be a number") from exc


def env_list(name, default):
    value = os.getenv(name)
    if value is None:
        return default
    return [item.strip() for item in value.split(",") if item.strip()]


DEFAULT_BOOTSTRAP = [
    'router.utorrent.com:6881',
    'router.bitcomet.com:6881',
    'router.bittorrent.com:6881',
    'dht.transmissionbt.com:6881'
]

BOOTSTRAP = env_list("BOOTSTRAP", DEFAULT_BOOTSTRAP)
TORRENT_DIR = os.getenv("TORRENT_DIR", "./torrent")
URL_TRACKER_LIST = os.getenv(
    "URL_TRACKER_LIST",
    "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best.txt"
)
RESUME_SAVE_TIMEOUT = env_int("RESUME_SAVE_TIMEOUT", 30)
METADATA_QUEUE_SIZE = env_int("METADATA_QUEUE_SIZE", 128)
METADATA_DRAIN_TIMEOUT = env_int("METADATA_DRAIN_TIMEOUT", 30)
MAX_TORRENTS = env_int("MAX_TORRENTS", 100)
TORRENT_TTL = env_int("TORRENT_TTL", 600)
STATUS_RENDER_INTERVAL = env_float("STATUS_RENDER_INTERVAL", 1.0)
STATUS_UPDATE_INTERVAL = env_float("STATUS_UPDATE_INTERVAL", 2.0)


def utc_now():
    """Return naive UTC for compatibility with the existing DateTime columns."""
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def get_http_session():
    global _HTTP_SESSION
    if _HTTP_SESSION is None:
        _HTTP_SESSION = requests.Session()
        atexit.register(_HTTP_SESSION.close)
    return _HTTP_SESSION


def safe_resume_path(name, info_hash):
    """Build a resume path that cannot escape OPTIONS.save_path."""
    safe_name = str(name or "").replace("/", "_").replace("\\", "_")
    safe_name = safe_name.strip().strip(".")[:200] or info_hash
    return os.path.join(OPTIONS.save_path, safe_name + ".fastresume")


class Base(DeclarativeBase):
    pass


class Torrent(Base):
    __tablename__ = "torrents"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    info_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)

    name: Mapped[str] = mapped_column(String(512))
    comment: Mapped[Optional[str]] = mapped_column(String(2048), nullable=True)
    created_by: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    creation_date: Mapped[Optional[dt.datetime]] = mapped_column(nullable=True)

    total_size: Mapped[int] = mapped_column(BigInteger)
    private: Mapped[bool] = mapped_column(Boolean, default=False)

    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime, default=utc_now
    )
    files: Mapped[List["TorrentFile"]] = relationship(
        back_populates="torrent",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    def to_dict(self) -> dict[str, object]:
        return {
            "info_hash": self.info_hash,
            "name": self.name,
            "comment": self.comment,
            "created_by": self.created_by,
            "creation_date": self.creation_date.isoformat() if self.creation_date else None,
            "total_size": self.total_size,
            "private": self.private,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "files": [
                {
                    "file_name": file.file_name,
                    "file_size": file.file_size,
                }
                for file in self.files
            ],
        }


class TorrentFile(Base):
    __tablename__ = "torrent_files"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    torrent_id: Mapped[int] = mapped_column(
            ForeignKey("torrents.id", ondelete="CASCADE"),
            index=True,
        )

    file_name: Mapped[str] = mapped_column(String(512))
    file_size: Mapped[int] = mapped_column(BigInteger)

    torrent: Mapped["Torrent"] = relationship(back_populates="files")


# -------------------- Console Abstraction --------------------

class WindowsConsole:
    def __init__(self):
        # 依赖外部 Console 模块
        import Console
        self.console = Console.getconsole()

    def clear(self):
        self.console.page()

    def write(self, s):
        self.console.write(s)

    def sleep_and_input(self, seconds):
        import msvcrt
        time.sleep(seconds)
        if msvcrt.kbhit():
            return msvcrt.getch().decode(errors='ignore')
        return None


class UnixConsole:
    def __init__(self):
        if not sys.stdin.isatty():
            self._termios = None
            self._select = None
            self.fd = None
            self.old = None
            return
        import termios
        import select

        self._termios = termios
        self._select = select

        self.fd = sys.stdin
        self.old = termios.tcgetattr(self.fd.fileno())
        new = termios.tcgetattr(self.fd.fileno())
        new[3] = new[3] & ~termios.ICANON
        new[6][termios.VTIME] = 0
        new[6][termios.VMIN] = 1
        termios.tcsetattr(self.fd.fileno(), termios.TCSADRAIN, new)

        atexit.register(self._onexit)

    def _onexit(self):
        if not self._termios or not self.fd:
            return
        self._termios.tcsetattr(self.fd.fileno(), self._termios.TCSADRAIN, self.old)

    def clear(self):
        sys.stdout.write('\033[2J\033[0;0H')
        sys.stdout.flush()

    def write(self, s):
        sys.stdout.write(s)
        sys.stdout.flush()

    def sleep_and_input(self, seconds):
        if not self._select or not self.fd:
            time.sleep(seconds)
            return None
        read, _, _ = self._select.select([self.fd.fileno()], [], [], seconds)
        if read:
            return self.fd.read(1)
        return None


def assemble_torrent_db_object(torrent_info):
    if isinstance(torrent_info, str) and os.path.exists(torrent_info):
        torrent_params = lt.load_torrent_file(torrent_info)
        torrent_info = torrent_params.ti
    if torrent_info.info_hashes().has_v1():
        info_hash = str(torrent_info.info_hashes().v1)
    else:
        info_hash = str(torrent_info.info_hashes().v2)

    name = torrent_info.name()

    total_size = torrent_info.total_size()

    private_flag = False
    try:
        private_flag = torrent_info.priv()
    except AttributeError:
        pass

    creation_date = None
    try:
        ts = torrent_info.creation_date()
        if ts:
            creation_date = dt.datetime.fromtimestamp(
                ts, tz=dt.timezone.utc
            ).replace(tzinfo=None)
    except Exception:
        pass

    files = []
    for file_entry in torrent_info.files():
        # Keep the established API/database unit (whole MiB). Changing this
        # requires an explicit migration for existing rows and remote clients.
        file_size = int(file_entry.size / 1024 / 1024)
        file_name = file_entry.path

        tf = TorrentFile(
            file_name=file_name,
            file_size=file_size
        )
        files.append(tf)

    torrent = Torrent(
        info_hash=info_hash,
        name=name,
        comment=getattr(torrent_info, "comment", lambda: None)() or None,
        created_by=getattr(torrent_info, "creator", lambda: None)() or None,
        creation_date=creation_date,
        total_size=total_size,
        private=private_flag,
        files=files
    )

    return torrent


class StorageMetrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.cohorts = {}
        self.counts = dict(created=0, skipped=0, failed=0, lookup_skip=0, lookup_drop=0, lookup_error=0, claim_busy=0)

    def record(self, status, count=1):
        with self.lock:
            self.counts[status or "failed"] += count

    def ack(self, hour, created, skipped):
        with self.lock:
            self.counts["created"] += created
            self.counts["skipped"] += skipped
            totals = self.cohorts.setdefault(hour, [0,0])
            totals[0] += created
            totals[1] += skipped

    def consume(self, with_cohorts=False):
        with self.lock:
            result = self.counts.copy()
            if with_cohorts:
                result["cohorts"] = self.cohorts
            self.cohorts = {}
            self.counts = dict.fromkeys(result, 0)
        result["duplicate_ratio"] = round(result["skipped"] / max(1, result["created"] + result["skipped"]), 4)
        return result


STORAGE_METRICS = StorageMetrics()
DELIVERY = None


def save_torrent_db_object(torrent):
    try:
        torrent_db_object = assemble_torrent_db_object(torrent)

        if not OPTIONS.use_local_storage:
            if not REMOTE_STORAGE_ENDPOINT:
                logging.warning("remote storage endpoint missing, skip save")
                return
            try:
                resp = get_http_session().post(
                    REMOTE_STORAGE_ENDPOINT,
                    json=torrent_db_object.to_dict(),
                    timeout=5
                )
                resp.raise_for_status()
                status = resp.json().get("status")
                if (resp.status_code, status) not in {(201, "created"), (200, "skipped")}:
                    raise ValueError("unexpected storage acknowledgement")
                return status
            except Exception as e:
                logging.warning("failed to post torrent object: %s", e)
            return None

        with Session(ENGINE) as session:
            exists = session.execute(
                select(Torrent).filter_by(info_hash=torrent_db_object.info_hash)
            ).scalar_one_or_none()
            if exists:
                return "skipped"
            session.add(torrent_db_object)
            session.commit()
            return "created"
    except Exception as e:
        logging.warning("failed to save torrent db object: %s", e)


def get_console():
    return WindowsConsole() if os.name == 'nt' else UnixConsole()


# -------------------- TTL Dict with fixes --------------------

class TTLDict(object):
    """简单 TTL 字典，用于在一定时间内去重 info_hash。"""

    def __init__(self, maxsize: int, ttl: float):
        self.maxsize = maxsize
        self.ttl = ttl
        self._data = {}
        self._lock = threading.Lock()

    def _purge_expired(self):
        now = time.monotonic()
        expired = [k for k, (_, exp) in self._data.items() if exp <= now]
        for k in expired:
            del self._data[k]

    def _get_unexpired(self, key):
        value, expires_at = self._data[key]
        if expires_at <= time.monotonic():
            del self._data[key]
            raise KeyError(key)
        return value

    def __delitem__(self, key):
        with self._lock:
            del self._data[key]

    def put(self, key, value):
        """Set a value, returning False when a new key exceeds capacity."""
        with self._lock:
            self._purge_expired()

            # 已存在则只更新值和过期时间
            if key in self._data:
                self._data[key] = (value, time.monotonic() + self.ttl)
                return True

            # 超过容量则拒绝插入
            if len(self._data) >= self.maxsize:
                return False

            self._data[key] = (value, time.monotonic() + self.ttl)
            return True

    def add_if_absent(self, key, value):
        """Reserve a new key without refreshing or replacing an existing key."""
        with self._lock:
            self._purge_expired()
            if key in self._data or len(self._data) >= self.maxsize:
                return False
            self._data[key] = (value, time.monotonic() + self.ttl)
            return True

    def __setitem__(self, key, value):
        self.put(key, value)

    def __getitem__(self, key):
        with self._lock:
            return self._get_unexpired(key)

    def get(self, key, default=None):
        try:
            return self[key]
        except KeyError:
            return default

    def __contains__(self, key):
        with self._lock:
            try:
                self._get_unexpired(key)
            except KeyError:
                return False
            return True

    def __len__(self):
        with self._lock:
            self._purge_expired()
            return len(self._data)

    def keys(self):
        with self._lock:
            self._purge_expired()
            return list(self._data.keys())

    def items(self):
        with self._lock:
            self._purge_expired()
            return [(k, v) for k, (v, _) in self._data.items()]

    def values(self):
        with self._lock:
            self._purge_expired()
            return [v for v, _ in self._data.values()]


# -------------------- Formatting helpers --------------------

def add_suffix(val):
    prefix = ['B', 'kB', 'MB', 'GB', 'TB']
    for i, unit in enumerate(prefix):
        if abs(val) < 1000:
            fmt = '%5.3g%s' if i == 0 else '%4.3g%s'
            return fmt % (val, unit)
        val /= 1000
    return '%6.3gPB' % val


def progress_bar(progress, width):
    assert 0 <= progress <= 1
    progress_chars = int(progress * width + 0.5)
    return progress_chars * '#' + (width - progress_chars) * '-'


# -------------------- Printing helpers --------------------

def print_peer_info(peers):
    out = (' down    (total )   up     (total )'
           '  q  r flags  block progress  client\n')

    for p in peers:
        out += '%s/s ' % add_suffix(p.down_speed)
        out += '(%s) ' % add_suffix(p.total_download)
        out += '%s/s ' % add_suffix(p.up_speed)
        out += '(%s) ' % add_suffix(p.total_upload)
        out += '%2d ' % p.download_queue_length
        out += '%2d ' % p.upload_queue_length

        out += 'I' if p.flags & lt.peer_info.interesting else '.'
        out += 'C' if p.flags & lt.peer_info.choked else '.'
        out += 'i' if p.flags & lt.peer_info.remote_interested else '.'
        out += 'c' if p.flags & lt.peer_info.remote_choked else '.'
        out += 'e' if p.flags & lt.peer_info.supports_extensions else '.'
        out += 'l' if p.flags & lt.peer_info.local_connection else 'r'
        out += ' '

        if p.downloading_piece_index >= 0 and p.downloading_total > 0:
            out += progress_bar(float(p.downloading_progress) / p.downloading_total, 15)
        else:
            out += progress_bar(0, 15)
        out += ' '

        if p.flags & lt.peer_info.handshake:
            cid = 'waiting for handshake'
        elif p.flags & lt.peer_info.connecting:
            cid = 'connecting to peer'
        else:
            cid = p.client

        out += '%s\n' % cid[:10]

    CONSOLE.write(out)


def print_download_queue(download_queue):
    out = ""
    for e in download_queue:
        out += '%4d: [' % e['piece_index']
        for b in e['blocks']:
            s = b['state']
            if s == 3:
                out += '#'
            elif s == 2:
                out += '='
            elif s == 1:
                out += '-'
            else:
                out += ' '
        out += ']\n'
    CONSOLE.write(out)


# -------------------- Trackers --------------------

def read_best_trackers():
    trackers = []
    try:
        resp = get_http_session().get(URL_TRACKER_LIST, timeout=10)
        resp.raise_for_status()
    except Exception as e:
        logging.warning("failed to fetch trackers list: %s", e)
        return trackers

    for line in resp.text.splitlines():
        tracker = line.strip(" \r")
        if tracker:
            trackers.append(tracker)
    return trackers


# -------------------- Torrent add / settings --------------------

def add_torrent(torrent, *, session=None, registry=None, live_handles=None, options=None, trackers=None):
    """支持 .torrent 路径 / 磁力 / v1 或 v2 info_hash。"""
    session = session if session is not None else SESSION
    registry = registry if registry is not None else TORRENTS
    live_handles = live_handles if live_handles is not None else LIVE_HANDLES
    options = options if options is not None else OPTIONS
    trackers = trackers if trackers is not None else TRACKERS
    tp = lt.add_torrent_params()
    reserved_info_hash = None

    if len(torrent) in {40, 64} and all(c in "0123456789abcdefABCDEF" for c in torrent):
        # 直接 info_hash
        info_hash_str = torrent.lower()
        if live_handles is not None and info_hash_str in live_handles:
            return False
        # Reserve capacity before adding to libtorrent. Assignment cannot
        # report a full TTLDict, so this must use the explicit API.
        if not registry.add_if_absent(info_hash_str, None):
            logging.debug("torrent duplicate or capacity reached")
            return False
        reserved_info_hash = info_hash_str
        if len(info_hash_str) == 40:
            torrent = f"magnet:?xt=urn:btih:{info_hash_str}"
        else:
            torrent = f"magnet:?xt=urn:btmh:1220{info_hash_str}"
        if options.download_mode and trackers:
            torrent += "&tr=" + "&tr=".join(trackers)

    try:
        if torrent.startswith('magnet:'):
            tp = lt.parse_magnet_uri(torrent)
        else:
            ti = lt.torrent_info(torrent)
            info_hashes = ti.info_hashes()
            if info_hashes.has_v1():
                info_hash = str(info_hashes.v1)
            else:
                info_hash = str(info_hashes.v2)
            resume_file = safe_resume_path(ti.name(), info_hash)
            if os.path.exists(resume_file):
                try:
                    with open(resume_file, 'rb') as f:
                        tp = lt.read_resume_data(f.read())
                except Exception as e:
                    logging.error('failed to read resume file "%s": %s', resume_file, e)
            tp.ti = ti

        if reserved_info_hash is None:
            candidate_hash = get_info_hash(tp.info_hashes)
            if candidate_hash is not None:
                if live_handles is not None and candidate_hash in live_handles:
                    return False
                if not registry.add_if_absent(candidate_hash, None):
                    logging.debug(
                        "torrent duplicate or capacity reached: %s",
                        candidate_hash
                    )
                    return False
                reserved_info_hash = candidate_hash

        tp.save_path = options.save_path
        tp.storage_mode = lt.storage_mode_t.storage_mode_sparse
        tp.flags |= lt.torrent_flags.duplicate_is_error | lt.torrent_flags.paused
        if not options.download_mode:
            tp.flags |= lt.torrent_flags.upload_mode
            if reserved_info_hash in PEERS:
                tp.peers = list(PEERS[reserved_info_hash])
        session.async_add_torrent(tp)
        # Tell the scheduler that async_add_torrent was submitted for this
        # attempt. The timestamp is used to disambiguate stale alerts
        # that arrive before the handle is registered via on_add_started.
        if not options.download_mode and SNIFF_SCHEDULER is not None and reserved_info_hash is not None:
            SNIFF_SCHEDULER.on_add_torrent_called(reserved_info_hash)
    except Exception:
        if reserved_info_hash is not None:
            try:
                del registry[reserved_info_hash]
            except KeyError:
                pass
        raise
    return True


def parse_option():
    parser = OptionParser()

    parser.add_option('-p', '--port', type='int', help='set listening port')
    parser.add_option('-i', '--listen-interface', type='string',
                      help='set interface for incoming connections')
    parser.add_option('-o', '--outgoing-interface', type='string',
                      help='set interface for outgoing connections')
    parser.add_option('-d', '--max-download-rate', type='float',
                      help='max download rate in kB/s, 0 means infinite')
    parser.add_option('-u', '--max-upload-rate', type='float',
                      help='max upload rate in kB/s, 0 means infinite')
    parser.add_option('-s', '--save-path', type='string',
                      help='path where the downloaded files should be placed')
    parser.add_option('-r', '--proxy-host', type='string',
                      help="HTTP proxy host and port (host:port)")

    parser.add_option('--print_peer_info', type='int', help='print torrent peer info')
    parser.add_option('--print_download_queue', type='int', help='print torrent download queue')
    parser.add_option('--print_alerts_log', type='int', help='print internal alerts log')
    parser.add_option('--download_mode', type='int', help='download mode (1) or sniff-only (0)')
    parser.add_option('--enable_dht', type='int', help='enable dht (1/0)')
    parser.add_option('--use_local_storage', type='int', help='enable local storage (1/0)')
    parser.add_option(
        '--management-host', type='string',
        help='management HTTP bind address (default: MANAGEMENT_HOST or 127.0.0.1)'
    )
    parser.add_option(
        '--management-port', type='int',
        help='management HTTP port; 0 disables it (default: MANAGEMENT_PORT or 8080)'
    )
    parser.add_option(
        '--management-allow-remote', action='store_true',
        help='explicitly permit a non-loopback management bind'
    )

    parser.set_defaults(
        port=6881,
        listen_interface='0.0.0.0',
        outgoing_interface='',
        max_download_rate=0,
        max_upload_rate=0,
        save_path='./save_path',
        proxy_host='',
        print_peer_info=0,
        print_download_queue=0,
        print_alerts_log=0,
        download_mode=0,
        enable_dht=1,
        use_local_storage=0,
        management_host=os.getenv("MANAGEMENT_HOST", "127.0.0.1"),
        management_port=env_int("MANAGEMENT_PORT", 8080),
        management_allow_remote=False,
    )

    (options, args) = parser.parse_args()

    if options.port < 0 or options.port > 65535:
        options.port = 6881

    options.max_upload_rate *= 1000
    options.max_download_rate *= 1000

    if options.max_upload_rate <= 0:
        options.max_upload_rate = -1
    if options.max_download_rate <= 0:
        options.max_download_rate = -1

    return options, args


def init_settings():
    alert_mask = (
        lt.alert.category_t.error_notification
        | lt.alert.category_t.storage_notification
        | lt.alert.category_t.status_notification
        | lt.alert.category_t.dht_notification
        | lt.alert.category_t.dht_operation_notification
    )
    host = OPTIONS.listen_interface
    if ":" in host and not host.startswith("["):
        host = "[" + host + "]"
    interfaces = f"{host}:{OPTIONS.port}"
    if (not getattr(OPTIONS, "download_mode", False) and host == "0.0.0.0"
            and env_int("SNIFF_IPV6", 0) and socket.has_ipv6):
        interfaces += f",[::]:{OPTIONS.port}"
    settings = {
        'user_agent': 'python_client/' + lt.__version__,
        'enable_dht': bool(OPTIONS.enable_dht),
        'dht_bootstrap_nodes': ",".join(BOOTSTRAP),
        'listen_interfaces': interfaces,
        'download_rate_limit': int(OPTIONS.max_download_rate),
        'upload_rate_limit': int(OPTIONS.max_upload_rate),
        'alert_mask': alert_mask,
        'active_limit': MAX_TORRENTS,
        'connections_limit': 200,
        'outgoing_interfaces': OPTIONS.outgoing_interface,
    }

    if not getattr(OPTIONS, "download_mode", False):
        # Match native auto-management to scheduler capacity.
        settings["active_downloads"] = min(MAX_TORRENTS, max(1, env_int("SNIFF_MAX_IN_FLIGHT", 16)))

    if OPTIONS.proxy_host:
        host_port = OPTIONS.proxy_host.split(':', 1)
        if len(host_port) == 2:
            settings['proxy_hostname'] = host_port[0]
            try:
                settings['proxy_port'] = int(host_port[1])
            except ValueError:
                logging.warning("invalid proxy port: %s", host_port[1])
            settings['proxy_type'] = lt.proxy_type_t.http

    return settings


# -------------------- Status & alert helpers --------------------

def check_status():
    if not OPTIONS.download_mode:
        return

    CONSOLE.clear()

    for info_hash, handle in LIVE_HANDLES.items():
        out = ''
        if not handle or not handle.is_valid():
            continue

        status = handle.status()

        out += 'name: %s\n' % status.name

        if status.state != lt.torrent_status.seeding:
            state_str = [
                'queued',
                'checking',
                'downloading metadata',
                'downloading',
                'finished',
                'seeding',
                '',
                'checking fastresume'
            ]

            state_idx = int(status.state)
            if 0 <= state_idx < len(state_str):
                out += state_str[state_idx] + ' '

            out += '%5.4f%% ' % (status.progress * 100)
            out += progress_bar(status.progress, 49)
            out += '\n'

            out += 'total downloaded: %d Bytes\n' % status.total_done
            out += 'peers: %d seeds: %d distributed copies: %d\n' % (
                status.num_peers,
                status.num_seeds,
                getattr(status, 'distributed_copies', 0)
            )
            out += '\n'

        out += 'download: %s/s (%s) ' % (
            add_suffix(status.download_rate),
            add_suffix(status.total_download)
        )
        out += 'upload: %s/s (%s) ' % (
            add_suffix(status.upload_rate),
            add_suffix(status.total_upload)
        )
        out += '\n'

        if status.state != lt.torrent_status.seeding:
            out += 'info-hash: %s\n' % info_hash
            out += 'next announce: %s\n' % status.next_announce
            out += 'tracker: %s\n' % status.current_tracker

        CONSOLE.write(out)

        if OPTIONS.print_peer_info:
            print_peer_info(handle.get_peer_info())
        if OPTIONS.print_download_queue:
            print_download_queue(handle.get_download_queue())

        if status.state != lt.torrent_status.seeding:
            try:
                out = '\n'
                fp = handle.file_progress()
                ti = status.torrent_file
                if ti is not None:
                    fs = ti.files()
                    for idx, p in enumerate(fp):
                        size = float(fs.file_size(idx))
                        if size > 0:
                            prog = p / size
                        else:
                            prog = 0.0
                        out += progress_bar(prog, 20)
                        out += ' ' + fs.file_path(idx) + '\n'
                    CONSOLE.write(out)
            except Exception:
                # 读取 file_progress 过程中有可能抛异常，忽略
                pass

    lines = [
        76 * '-' + '\n',
        '(q)uit, (p)ause, (u)npause, (r)eannounce\n',
        76 * '-' + '\n',
    ]
    for line in lines:
        CONSOLE.write(line)


def persist_torrent_metadata(torrent_file, info_hash):
    """Persist metadata outside the latency-sensitive alert loop.

    Returns True on success, False on any failure. The caller (the
    metadata worker) surfaces the result to the sniff scheduler so that
    failed writes enter cooldown rather than silently looping.
    """

    try:
        torrent_obj = lt.create_torrent(torrent_file)
        os.makedirs(TORRENT_DIR, exist_ok=True)
        if DELIVERY is not None:
            DELIVERY.put(assemble_torrent_db_object(torrent_file).to_dict(), lt.bencode(torrent_obj.generate()))
            return True
        status = save_torrent_db_object(torrent_file)
        STORAGE_METRICS.record(status)
        if not status:
            return False

        cache_store.write(TORRENT_DIR, info_hash, lt.bencode(torrent_obj.generate()))

        logging.debug("torrent cached to .torrent file")
        return True
    except Exception as e:
        logging.warning("failed to persist torrent metadata: %s", e)
        return False


def metadata_worker():
    """Background persistence worker.

    This runs on a worker thread and must NOT mutate scheduler state
    directly. Instead, it enqueues results via the thread-safe
    ``enqueue_persist_result`` method. The alert loop's
    ``drain_persist_results`` applies state transitions, and
    ``_drive_sniff_scheduler`` cleans up TORRENTS reservations on the
    alert-loop thread.
    """

    while not workers.stopping.is_set() or not METADATA_QUEUE.empty():
        workers.beat()
        try:
            item = METADATA_QUEUE.get(timeout=.25)
        except queue.Empty:
            continue
        success = False
        # Backwards compatibility: older code queued (torrent_file, info_hash);
        # newer code queues (torrent_file, info_hash, job_id).
        if len(item) == 3:
            torrent_file, info_hash, job_id = item
        else:
            torrent_file, info_hash = item
            job_id = 0
        try:
            success = persist_torrent_metadata(torrent_file, info_hash)
        finally:
            # Thread-safe result delivery: enqueue for the alert loop to
            # drain. Do NOT mutate scheduler state or delete TORRENTS
            # here; that must happen on the alert-loop thread.
            if SNIFF_SCHEDULER is not None:
                SNIFF_SCHEDULER.enqueue_persist_result(
                    info_hash, success, job_id
                )
            else:
                # No scheduler: legacy path. Safe to delete TORRENTS here
                # because the alert loop isn't tracking this hash.
                try:
                    del TORRENTS[info_hash]
                except KeyError:
                    pass
            METADATA_QUEUE.task_done()


def wait_for_metadata_jobs(timeout=METADATA_DRAIN_TIMEOUT):
    deadline = time.monotonic() + timeout
    while METADATA_QUEUE.unfinished_tasks and time.monotonic() < deadline:
        time.sleep(0.1)
    return METADATA_QUEUE.unfinished_tasks == 0


def handle_alert_metadata_received(a):
    # sniff 模式下只做缓存 .torrent
    if OPTIONS.download_mode or not isinstance(a, lt.metadata_received_alert):
        return

    handle = a.handle
    if not handle.is_valid():
        return

    handle.pause()
    status = handle.status()
    torrent_file = status.torrent_file

    try:
        info_hashes = (torrent_file.info_hashes() if torrent_file is not None
                       else status.info_hashes)
        info_hash = get_info_hash(info_hashes)
    except Exception as e:
        logging.warning("failed to read torrent info-hash: %s", e)
        info_hash = get_handle_info_hash(handle)

    scheduler = SNIFF_SCHEDULER

    # torrent_file missing: metadata acquisition produced nothing usable.
    if torrent_file is None:
        if scheduler is not None and info_hash is not None:
            # Validate handle ownership before tearing down. A stale
            # missing-metadata alert from an old attempt must not cancel
            # a newer attempt's in-flight acquisition.
            scheduler.on_metadata_missing(info_hash, handle=handle)
        _teardown_metadata_handle_by_handle(handle, info_hash)
        return

    if info_hash is None:
        logging.warning("dropping metadata with no valid info-hash")
        _teardown_metadata_handle_by_handle(handle, None)
        return

    # Determine whether the scheduler actively owns this hash. Active
    # ownership means IN_FLIGHT, PENDING_REMOVAL, or PERSISTING. States
    # like COOLDOWN or QUEUED are historical; a management API add for
    # the same hash during cooldown should proceed with legacy
    # persistence.
    scheduler_owned = False
    scheduler_job_id = 0
    scheduler_queue_full = False
    if scheduler is not None:
        if scheduler.is_active_owner(info_hash):
            # Scheduler actively owns this hash; validate handle ownership.
            job_id = scheduler.on_metadata_received(info_hash, handle=handle)
            if job_id is None:
                # Stale alert: handle didn't match. Don't queue
                # persistence; just tear down the handle (but only if
                # this handle belongs to us).
                _teardown_metadata_handle_by_handle(handle, info_hash)
                return
            scheduler_owned = True
            scheduler_job_id = job_id
        # else: scheduler doesn't actively own this hash (e.g. during
        # cooldown from a previous attempt, or management API added it);
        # proceed with legacy persistence.
    # If no scheduler, also proceed with legacy persistence.

    if HISTORY is not None:
        try:
            created = torrent_file.creation_date()
        except (RuntimeError, AttributeError, OverflowError):
            created = None
        history_call(HISTORY.classify, info_hash, created)
    queued = False
    if not TORRENTS.put(info_hash, None):
        logging.warning("torrent capacity reached, dropping metadata")
    else:
        try:
            METADATA_QUEUE.put_nowait((torrent_file, info_hash, scheduler_job_id))
            queued = True
        except queue.Full:
            logging.warning("metadata queue full, dropping torrent")

    if not queued:
        # Persistence queue full or TORRENTS full: release the
        # scheduler's slot and enter cooldown (only if we owned it).
        if scheduler_owned:
            scheduler.on_persist_queue_full(info_hash)
            scheduler_queue_full = True
        try:
            del TORRENTS[info_hash]
        except KeyError:
            pass

    # Keep a TTL reservation while the background worker persists this hash.
    if not queued or scheduler_queue_full:
        _teardown_metadata_handle_by_handle(handle, info_hash)
    else:
        SESSION.remove_torrent(handle)
        if LIVE_HANDLES is not None:
            LIVE_HANDLES.discard(info_hash)


def _teardown_metadata_handle_by_handle(handle, info_hash):
    """Remove a handle from the session.

    Only discards from LIVE_HANDLES when the handle reference in the
    registry matches this handle, so a stale alert cannot discard a
    newer handle that was registered for the same info_hash.
    """

    SESSION.remove_torrent(handle)
    if info_hash is not None and LIVE_HANDLES is not None:
        # Only discard if LIVE_HANDLES still points at this handle.
        if LIVE_HANDLES.get(info_hash) == handle:
            LIVE_HANDLES.discard(info_hash)


def _seconds_until_next_cleanup(target_hour=3):
    now = dt.datetime.now()
    next_run = now.replace(
        hour=target_hour, minute=0, second=0, microsecond=0
    )
    if next_run <= now:
        next_run += dt.timedelta(days=1)
    return max(1, int((next_run - now).total_seconds()))


def cleanup_old_cache_files(days=7):
    if not os.path.isdir(TORRENT_DIR):
        return
    cutoff = time.time() - days * 24 * 3600
    cache_store.cleanup(TORRENT_DIR, cutoff)


def cache_cleanup_loop():
    while not workers.stopping.is_set():
        workers.beat()
        delay = _seconds_until_next_cleanup()
        if not workers.stopping.wait(min(30, delay)) and delay <= 30:
            try:
                cleanup_old_cache_files()
            except (OSError, sqlite3.Error):
                logging.warning("cache cleanup failed")


PEERS = TTLCache(maxsize=4096, ttl=180)


def public_endpoint(ip, port):
    try:
        addr = ipaddress.ip_address(str(ip))
        if (addr.is_global and not addr.is_multicast and not addr.is_reserved
                and "%" not in str(addr) and 1 <= port <= 65535):
            return str(addr), port
    except (ValueError, TypeError):
        pass
    return None


class Sampler:
    """Rate-limited BEP 51 sampling with per-endpoint backoff."""
    def __init__(self, interval, pool=None):
        self.pool = pool
        self.regions = None
        self.interval = self.base_interval = max(5, interval)
        self.pending = {}
        self.routes = {}
        self.follow = deque(maxlen=64)
        self.hop_limit = max(0,min(8,env_int("SNIFF_TRAVERSAL_HOPS",3)))
        self.max_pending = max(1, min(16, env_int("SNIFF_SAMPLE_CONCURRENCY", 4)))
        self.timeout = max(5, env_int("SNIFF_SAMPLE_TIMEOUT", 20))
        self.outcomes = deque(maxlen=20)
        self.window = [0, 0, 0, 0]
        self.auto = bool(env_int("SNIFF_AUTO_TUNE", 1))
        self.pressure = False
        self.pressure_windows = 0
        self.requests = self.replies = self.timeouts = 0
        self.families = []
        self.family_cursor = 0
        self.health_at = 0
        self.health = {f: dict(sent=0, replies=0, timeouts=0, samples=0, errors=0) for f in (4, 6)}
        self.refresh = self.next_query = 0
        self.nodes = TTLCache(maxsize=2048, ttl=1800)
        self.cooldown = TTLCache(maxsize=8192, ttl=86400)

    def outcome(self, success, novel=0):
        if not self.auto or self.pressure:
            return
        self.outcomes.append((success, novel))
        if len(self.outcomes) < 10:
            return
        rate = sum(ok for ok, _ in self.outcomes) / len(self.outcomes)
        # Unresponsive contacts lose their own score. They are not evidence
        # of host overload. Recover to the configured rate after a poor run.
        if rate < .3:
            self.interval = self.base_interval
        elif rate > .7 and any(n for _, n in self.outcomes):
            self.interval = max(5, self.interval*.8)
        self.outcomes.clear()

    def tune(self, state, overloaded):
        if not self.auto:
            return
        if state is not None:
            self.pool.explore = state == "low_yield"
        self.pressure_windows = self.pressure_windows+1 if overloaded else 0
        if overloaded and self.pressure_windows >= 2:
            self.pressure = True
            self.interval = min(self.base_interval*4, max(self.base_interval, self.interval*1.5))
            self.outcomes.clear()
        elif not overloaded and self.pressure:
            self.interval = max(self.base_interval, self.interval*.8)
            self.pressure = self.interval > self.base_interval

    def tick(self, session, now):
        for ep, start in list(self.pending.items()):
            if now-start >= self.timeout:
                del self.pending[ep]
                self.routes.pop(ep,None)
                self.timeouts += 1
                self.health[6 if ":" in ep[0] else 4]["timeouts"] += 1
                self.pool.failed(ep)
                self.outcome(False)
        if self.pool:
            self.pool.maintain()
        if now >= self.refresh:
            self.refresh = now + 60
            # libtorrent stores each local ID followed by the packed address.
            state = session.save_state().get(b"dht state", {})
            ids = state.get(b"node-id", [])
            self.families = sorted({6 if len(raw) == 36 else 4 for raw in ids if isinstance(raw, bytes) and len(raw) in (20,24,36)})
            if not ids:
                self.refresh = now + 5
            for raw in ids:
                if isinstance(raw, bytes) and len(raw) in (20, 24, 36):
                    session.dht_live_nodes(lt.sha1_hash(raw[:20]))
        if now >= self.health_at:
            self.health_at = now + 60
            logging.info("sniff-network families=%s v4=%s v6=%s pending=%d interval=%.1f",
                         self.families, self.health[4], self.health[6], len(self.pending), self.interval)
        if now < self.next_query or len(self.pending) >= self.max_pending:
            return
        self.next_query = now + self.interval
        if self.pool:
            assigned = self.regions.current(now) if self.regions else None
            if assigned is not None and not assigned:
                return
            ep = None
            hops = 0
            target = None
            while self.follow:
                candidate, goal, depth, bound = self.follow.popleft()
                family = 6 if ":" in candidate[0] else 4
                if family not in self.families or (assigned is not None and goal[0] not in assigned):
                    continue
                distance = self.pool.distance(candidate,goal)
                if distance is not None and distance < bound:
                    ep, target, hops = candidate, goal, depth
                    break
            for _ in ([] if ep else self.families):
                family = self.families[self.family_cursor % len(self.families)]
                self.family_cursor += 1
                ep = self.pool.pick(family)
                if ep:
                    break
            if ep and public_endpoint(*ep):
                if target is None:
                    target = self.pool.target(assigned)
                distance = self.pool.distance(ep,target)
                if distance is None:
                    return
                self.routes[ep] = (target,hops,distance)
                self.pool.sent(ep)
                self.pending[ep] = now
                self.requests += 1
                self.window[0] += 1
                self.health[family]["sent"] += 1
                try:
                    session.dht_sample_infohashes(ep, lt.sha1_hash(target))
                except (RuntimeError, ValueError):
                    self.health[family]["errors"] += 1
                    self.pending.pop(ep)
                    self.routes.pop(ep,None)
                    self.pool.failed(ep)
                    self.outcome(False)
            return
        while self.nodes:
            endpoint, _ = self.nodes.popitem()
            if self.cooldown.get(endpoint, 0) > now:
                continue
            self.cooldown[endpoint] = now + 3600
            session.dht_sample_infohashes(endpoint, lt.sha1_hash(os.urandom(20)))
            break

    def receive(self, alert, now):
        if not isinstance(alert, (lt.dht_live_nodes_alert, lt.dht_sample_infohashes_alert)):
            return
        if isinstance(alert, lt.dht_sample_infohashes_alert):
            info = tuple(alert.endpoint), alert.interval, alert.samples
        else:
            info = None
        self.response(alert.nodes, info, now, discover)

    def response(self, nodes, info, now, publish):
        route = best = None
        if info:
            endpoint, delay, samples = info
            start = self.pending.pop(endpoint, None)
            route = self.routes.pop(endpoint,None)
            if (self.pool and start is None) or (not self.pool and endpoint not in self.cooldown):
                return
            if hasattr(delay, "total_seconds"):
                delay = delay.total_seconds()
            self.cooldown[endpoint] = now + max(60, int(delay))
            hashes = [str(h) for h in list(samples)[:256]]
            if self.pool:
                novel = self.pool.samples(endpoint, hashes)
                self.pool.replied(endpoint, max(60, int(delay)), len(hashes), novel, max(0, now-start))
                self.replies += 1
                self.window[1] += 1
                self.window[2] += novel
                self.window[3] += len(hashes)
                stats = self.health[6 if ":" in endpoint[0] else 4]
                stats["replies"] += 1
                stats["samples"] += len(hashes)
                self.outcome(True, novel)
            for sample in hashes:
                publish(sample, 1)
        for node in nodes:
            endpoint = public_endpoint(*node["endpoint"])
            if endpoint and self.pool:
                self.pool.observe(endpoint, str(node["nid"]))
                if route and route[1] < self.hop_limit:
                    distance = self.pool.distance(endpoint,route[0])
                    if distance is not None and distance < route[2] and (best is None or distance < best[0]):
                        best = distance, endpoint
            elif endpoint and self.cooldown.get(endpoint, 0) <= now:
                self.nodes[endpoint] = True
        if best:
            self.follow.append((best[1],route[0],route[1]+1,route[2]))


class HistoryWorker:
    """One SQLite owner. Never pass native alert wrappers to another thread."""
    def __init__(self, directory, interval):
        self.directory = directory
        self.interval = interval
        self.fresh = TTLCache(maxsize=32768,ttl=600)
        self.commands = queue.Queue(8192)
        self.control = queue.Queue(256)
        self.results = queue.Queue(2048)
        self.drops = 0
        self.next_tick = 0
        self.regions = None
        self.stopping = threading.Event()
        self.thread = workers.start(self.run, "discovery", self.stopping)

    def submit(self, name, *args, control=False):
        try:
            (self.control if control else self.commands).put_nowait((name, args))
        except queue.Full:
            self.drops += 1

    def observe_hash(self, key, priority, endpoint):
        self.submit("observe_hash", key, priority, endpoint)
        if priority >= 2:
            peers = self.fresh.setdefault(key,set())
            if endpoint and len(peers)<2:
                peers.add(endpoint)
            return 5 if len(peers)>=2 else priority+1
        return priority

    def classify(self, key, created):
        self.submit("classify", key, created)

    def receive(self, alert, now):
        sample = isinstance(alert, lt.dht_sample_infohashes_alert)
        if sample or isinstance(alert, lt.dht_live_nodes_alert):
            nodes = [dict(endpoint=tuple(n["endpoint"]), nid=str(n["nid"])) for n in alert.nodes]
            info = (tuple(alert.endpoint),alert.interval,[str(h) for h in alert.samples]) if sample else None
            self.submit("response", nodes, info, now, control=True)

    def tick(self, session, now):
        for _ in range(256):
            try:
                discover(*self.results.get_nowait())
            except queue.Empty:
                break
        if now >= self.next_tick:
            self.submit("tick", session, now, control=True)
            self.next_tick = now + .45

    def publish(self, key, priority):
        try:
            self.results.put_nowait((key,priority))
        except queue.Full:
            self.drops += 1

    def run(self):
        limit = env_int("SNIFF_NODE_LIMIT", 50000)
        try:
            pool = NodePool(os.path.join(self.directory,"discovery.sqlite3"),limit)
        except sqlite3.Error:
            logging.warning("discovery database unavailable, using volatile history")
            pool = NodePool(":memory:",limit)
        sampler = Sampler(self.interval,pool) if self.interval > 0 else None
        try:
            while not self.stopping.is_set() or not self.commands.empty() or not self.control.empty():
                workers.beat()
                try:
                    try:
                        action,args = self.control.get_nowait()
                    except queue.Empty:
                        action,args = self.commands.get(timeout=.1)
                except queue.Empty:
                    continue
                try:
                    if action == "tick" and sampler:
                        sampler.regions = self.regions
                        sampler.tick(*args)
                    elif action == "response" and sampler:
                        sampler.response(*args, publish=self.publish)
                    elif action == "window":
                        storage, snapshot, busy = args
                        state = pool.record_window(storage, snapshot, sampler)
                        if sampler:
                            sampler.tune(state, busy)
                        logging.info("sniff-history trend=%s drops=%d", state, self.drops)
                    else:
                        getattr(pool, action)(*args)
                    pool.maintain()
                except sqlite3.Error:
                    pool.db.rollback()
                    logging.warning("discovery database unavailable, keeping passive discovery")
                    if self.stopping.wait(1):
                        break
        finally:
            pool.close()

    def close(self):
        self.stopping.set()
        self.thread.join(timeout=5)


SAMPLER = None
HISTORY = None
HISTORY_RETRY = 0.0


def history_call(operation, *args, fallback=None):
    """An optional discovery DB fault must not break passive metadata acquisition."""
    global HISTORY_RETRY
    if time.monotonic() < HISTORY_RETRY:
        return fallback
    try:
        return operation(*args)
    except sqlite3.Error:
        HISTORY_RETRY = time.monotonic() + 60
        logging.warning("discovery SQLite unavailable, pausing active history for 60s")
        if HISTORY is not None:
            try:
                HISTORY.db.rollback()
            except sqlite3.Error:
                pass
        return fallback


def handle_alert_announce_peer(a):
    # sniff 模式下才根据 DHT announce 添加种子
    if OPTIONS.download_mode:
        return

    # Native incoming alerts provide the resolved port, including implied_port.
    if isinstance(a, getattr(lt, "dht_announce_alert", ())):
        key = str(a.info_hash)
        endpoint = public_endpoint(a.ip, a.port)
        if endpoint:
            peers = PEERS.get(key, ())
            if endpoint not in peers:
                PEERS[key] = (endpoint, *peers[:3])
            handle = SNIFF_SCHEDULER.handle_for(key) if SNIFF_SCHEDULER else None
            if handle is not None and endpoint not in peers:
                connect_source(handle, endpoint)
        return discover(key, 3 if endpoint else 2, endpoint)
    if isinstance(a, getattr(lt, "dht_get_peers_alert", ())):
        return discover(str(a.info_hash), 0)
    if hasattr(lt, "dht_announce_alert") or not isinstance(a, lt.dht_pkt_alert):
        return

    try:
        pkt = bytes(a.pkt_buf)
    except Exception:
        if SNIFF_SCHEDULER is not None:
            SNIFF_SCHEDULER.diagnostics.announce_peer_invalid += 1
        return

    try:
        data = lt.bdecode(pkt)
    except Exception:
        if SNIFF_SCHEDULER is not None:
            SNIFF_SCHEDULER.diagnostics.announce_peer_invalid += 1
        return

    if data.get(b'y') != b'q' or data.get(b'q') != b'announce_peer':
        return

    args = data.get(b'a', {})
    info_hash_bytes = args.get(b'info_hash')
    if not info_hash_bytes:
        return

    try:
        info_hash_obj = lt.sha1_hash(info_hash_bytes)
        info_hash = str(info_hash_obj)
    except Exception:
        if SNIFF_SCHEDULER is not None:
            SNIFF_SCHEDULER.diagnostics.announce_peer_invalid += 1
        return

    discover(info_hash, 2)


def connect_source(handle, endpoint):
    try:
        handle.connect_peer(endpoint)
    except (RuntimeError, ValueError):
        logging.debug("announce peer unavailable")


def discover(info_hash, priority, endpoint=None):
    if DELIVERY is not None and DELIVERY.paused:
        return
    if HISTORY is not None:
        priority = history_call(HISTORY.observe_hash, info_hash, priority, endpoint, fallback=priority)
    if (DELIVERY is not None and info_hash not in TORRENTS
            and info_hash not in LIVE_HANDLES
            and SNIFF_SCHEDULER.state_of(info_hash) in (None, CandidateState.COOLDOWN)
            and not SNIFF_SCHEDULER.cooldowns.is_blocked(info_hash, time.monotonic())
            and not cache_store.contains(TORRENT_DIR, info_hash)):
        if DELIVERY.token and priority < 2 and len(DELIVERY.waiting) + SNIFF_SCHEDULER.queued_count() >= SNIFF_SCHEDULER.config.max_queue_size:
            STORAGE_METRICS.record("lookup_drop")
            return
        DELIVERY.submit(info_hash, priority)
        return
    admit(info_hash, priority)


def admit(info_hash, priority):
    scheduler = SNIFF_SCHEDULER
    cache_exists = cache_store.contains(TORRENT_DIR, info_hash)
    session_known = info_hash in TORRENTS or (
        LIVE_HANDLES is not None and info_hash in LIVE_HANDLES
    )

    if scheduler is None:
        # Scheduler disabled (shouldn't happen in sniff mode, but be defensive).
        if cache_exists:
            logging.debug("torrent local detected: skip")
            return
        if session_known:
            logging.debug("torrent running detected: skip")
            return
        logging.debug("torrent admitted (no scheduler)")
        add_torrent(info_hash)
        return

    admission = scheduler.on_announce(
        info_hash,
        cache_exists=cache_exists,
        session_known=session_known,
        defer=bool(DELIVERY and DELIVERY.token),
        priority=max(4, priority) if len(PEERS.get(info_hash, ())) > 1 else priority,
    )

    if admission is Admission.ADMITTED_STARTED:
        _start_sniff_acquisition(info_hash)
        return

    if admission is Admission.ADMITTED_QUEUED:
        logging.debug("torrent queued for later start")
        return

    if admission is Admission.SKIP_CACHED:
        logging.debug("torrent local detected: skip")
    elif admission is Admission.SKIP_KNOWN_TO_SESSION:
        logging.debug("torrent running detected: skip")
    elif admission is Admission.SKIP_IN_FLIGHT:
        logging.debug("torrent in-flight: skip")
    elif admission is Admission.SKIP_PENDING:
        logging.debug("torrent pending: skip")
    elif admission is Admission.SKIP_PERSISTING:
        logging.debug("torrent persisting: skip")
    elif admission is Admission.SKIP_COOLDOWN:
        logging.debug("torrent cooldown: skip")
    elif admission is Admission.DROP_QUEUE_FULL:
        logging.debug("torrent queue full: drop")


def _start_sniff_acquisition(info_hash):
    """Call ``add_torrent`` for a scheduler-admitted hash.

    Reports sync failures back to the scheduler so its in-flight slot is
    released. Isolate failed starts so later promotions still run.
    """

    logging.debug("starting sniff acquisition")
    try:
        accepted = add_torrent(info_hash)
    except Exception as exc:
        if SNIFF_SCHEDULER is not None:
            SNIFF_SCHEDULER.on_sync_add_failure(info_hash)
        logging.warning("sniff acquisition rejected: %s", type(exc).__name__)
        return
    if not accepted and SNIFF_SCHEDULER is not None:
        SNIFF_SCHEDULER.on_sync_add_failure(info_hash)


def get_info_hash(info_hashes):
    """Return a string info-hash, preferring v1 for DHT compatibility."""
    ihs = info_hashes
    if ihs.has_v1():
        return str(ihs.v1)
    if ihs.has_v2():
        return str(ihs.v2)
    return None


def get_handle_info_hash(handle):
    try:
        if not handle.is_valid():
            return None
        return get_info_hash(handle.status().info_hashes)
    except Exception:
        return None


def add_handle_torrents(handle, info_hash=None):
    info_hash = info_hash or get_handle_info_hash(handle)
    if info_hash is None:
        return False
    if LIVE_HANDLES is not None and not LIVE_HANDLES.put(info_hash, handle):
        return False
    # The TTL cache is only a short-lived deduplication hint. A full or
    # expired cache must never evict a valid handle from the live inventory.
    TORRENTS.put(info_hash, handle)
    return True


def del_handle_torrents(handle, info_hash=None):
    info_hash = info_hash or get_handle_info_hash(handle)
    if info_hash is None:
        return
    if LIVE_HANDLES is not None:
        LIVE_HANDLES.discard(info_hash)
    try:
        del TORRENTS[info_hash]
    except KeyError:
        pass


def handle_alert_state_update(a):
    if isinstance(a, lt.state_update_alert):
        for s in a.status:
            if not s.handle.is_valid():
                continue
            info_hash = get_info_hash(s.info_hashes)
            if not add_handle_torrents(s.handle, info_hash):
                logging.warning("torrent capacity reached, removing torrent")
                SESSION.remove_torrent(s.handle)


def handle_alert_add_torrent(a):
    if not isinstance(a, lt.add_torrent_alert):
        return

    scheduler = SNIFF_SCHEDULER
    handle = a.handle

    if not handle.is_valid():
        try:
            info_hash = get_info_hash(a.params.info_hashes)
        except AttributeError:
            info_hash = None
        if info_hash:
            if scheduler is not None:
                # Pass the invalid handle so the scheduler can reject
                # stale invalid alerts that arrive after a newer attempt
                # has already recorded a valid handle for the same hash.
                scheduler.on_invalid_handle_alert(info_hash, alert_handle=handle)
            if TORRENTS.get(info_hash) is None:
                try:
                    del TORRENTS[info_hash]
                except KeyError:
                    pass
        return

    handle.set_max_connections(60)
    handle.set_max_uploads(-1)
    if not add_handle_torrents(handle):
        logging.warning("torrent capacity reached, removing added torrent")
        SESSION.remove_torrent(handle)
        return

    if scheduler is not None:
        try:
            info_hash = get_info_hash(a.params.info_hashes)
        except AttributeError:
            info_hash = None
        if info_hash is not None:
            # Determine whether this is a management-origin add. We use
            # two signals:
            # 1. The scheduler's state: if no candidate or candidate is
            #    in COOLDOWN/QUEUED (not actively tracking), the alert
            #    is definitely management-origin.
            # 2. The MANAGEMENT_ORIGIN_ADDS counter: if > 0, there's a
            #    pending management add for this hash.
            #
            # We only consume the counter when the scheduler's state
            # confirms the alert is for a non-active attempt. This
            # prevents a stale scheduler alert from consuming the
            # management marker when a real management alert is still
            # pending.
            scheduler_state = scheduler.state_of(info_hash)
            scheduler_active = scheduler_state in (
                CandidateState.IN_FLIGHT,
                CandidateState.PENDING_REMOVAL,
                CandidateState.PERSISTING,
            ) if scheduler_state is not None else False
            pending_count = MANAGEMENT_ORIGIN_ADDS.get(info_hash, 0)

            if not scheduler_active and pending_count > 0:
                # Scheduler is not actively tracking this hash AND we
                # have a pending management add. Treat as management.
                MANAGEMENT_ORIGIN_ADDS[info_hash] -= 1
                if MANAGEMENT_ORIGIN_ADDS[info_hash] <= 0:
                    del MANAGEMENT_ORIGIN_ADDS[info_hash]
                # Management add: pass through without scheduler validation.
                # The handle will be registered in LIVE_HANDLES/TORRENTS
                # by add_handle_torrents above.
            else:
                # Scheduler is actively tracking OR no pending management.
                # Let the scheduler decide.
                verdict = scheduler.on_add_started(info_hash, handle)
                if verdict is True:
                    for endpoint in PEERS.pop(info_hash, ()):
                        connect_source(handle, endpoint)
                if verdict is False:
                    # Scheduler rejected the alert (late alert for a
                    # previous attempt that has moved on). Remove the handle
                    # to restore the physical concurrency bound.
                    _safe_remove_late_handle(handle, info_hash)
                # verdict is True (scheduler accepted) or None (scheduler
                # doesn't own this hash, e.g. download-mode add): leave the
                # handle in place.


def _safe_remove_late_handle(handle, info_hash):
    """Remove a late add_torrent_alert's handle from the session.

    Retains TORRENTS/LIVE_HANDLES entries if SESSION.remove_torrent
    fails, and registers the handle in LATE_HANDLE_REMOVAL_RETRIES for
    indefinite retry on subsequent alert-loop iterations. This prevents
    a failed removal from silently leaking capacity.

    The warning log does NOT include the exception text (which could
    contain the info hash) to preserve the documented sniff-path logging
    policy (no per-hash logging).
    """

    try:
        SESSION.remove_torrent(handle)
    except Exception:
        # Registration for retry: keep the handle around for
        # _drive_sniff_scheduler to retry on the next iteration.
        LATE_HANDLE_REMOVAL_RETRIES.append((handle, info_hash, 0))
        # Redact both info hash and exception text: sniff-path logging
        # must not include per-hash information per the documented
        # privacy policy, and exception text could contain it.
        logging.warning(
            "failed to remove late handle; registered for retry"
        )
        return
    # Removal succeeded: clear tracking entries.
    if LIVE_HANDLES is not None:
        LIVE_HANDLES.discard(info_hash)
    try:
        del TORRENTS[info_hash]
    except KeyError:
        pass


def handle_alert_log(a):
    if OPTIONS.print_alerts_log:
        ALERTS_LOG.append(a.message())


def handle_alerts():
    alerts = SESSION.pop_alerts()
    for a in alerts:
        handle_alert_log(a)
        handle_alert_add_torrent(a)
        handle_alert_state_update(a)
        if SAMPLER is not None:
            history_call(SAMPLER.receive, a, time.monotonic())
        handle_alert_announce_peer(a)
        handle_alert_metadata_received(a)


def check_console(c):
    global ALIVE

    if not c:
        return

    c = c.lower()
    if c == 'r':
        if MANAGEMENT_DISPATCHER:
            MANAGEMENT_DISPATCHER.service.action("all", "reannounce")
    elif c == 'q':
        ALIVE = False
    elif c == 'p':
        if MANAGEMENT_DISPATCHER:
            MANAGEMENT_DISPATCHER.service.action("all", "pause")
    elif c == 'u':
        if MANAGEMENT_DISPATCHER:
            MANAGEMENT_DISPATCHER.service.action("all", "resume")


def print_alerts_log():
    if not OPTIONS.print_alerts_log:
        return

    alerts = list(ALERTS_LOG)
    ALERTS_LOG.clear()
    for a in alerts:
        CONSOLE.write(a + '\n')


# -------------------- Main alert loop --------------------

def _drive_sniff_scheduler(now):
    """Tick the sniff scheduler, drain results, remove timed-out handles.

    Called once per alert-loop iteration. When the scheduler is not
    initialised (download mode) this is a no-op.

    Timeout removal uses a two-phase protocol so the scheduler's slot
    bound reflects actual active acquisitions: ``tick`` returns handles
    whose acquisition has exceeded the timeout but does not release the
    slot; the caller removes each handle from the libtorrent session and
    tracking maps, then ``ack_handle_removed`` releases the slot. This
    prevents a stale handle from continuing to consume a slot after the
    scheduler has moved on.

    Persist results are drained on the alert-loop thread (not the worker
    thread), and TORRENTS cleanup happens here too. This keeps all
    scheduler state mutations on a single thread.
    """

    scheduler = SNIFF_SCHEDULER
    if scheduler is None:
        return

    if DELIVERY is not None and DELIVERY.token:
        DELIVERY.poll_leases(now,scheduler,_start_sniff_acquisition)
    if DELIVERY is not None and not DELIVERY.paused:
        DELIVERY.drain(admit)

    # Drain persist results and clean up TORRENTS on the alert-loop thread.
    completed_jobs = scheduler.drain_persist_results(now=now)
    for info_hash, _ in completed_jobs:
        try:
            del TORRENTS[info_hash]
        except KeyError:
            pass

    def _cache_exists(info_hash):
        return cache_store.contains(TORRENT_DIR, info_hash)

    def _session_known(info_hash):
        return info_hash in TORRENTS or (
            LIVE_HANDLES is not None and info_hash in LIVE_HANDLES
        )

    def inventory():
        result = {}
        for handle in SESSION.get_torrents():
            if handle.is_valid():
                key = get_info_hash(handle.status().info_hashes)
                if not key:
                    raise ValueError("incomplete session inventory")
                result[key] = handle
        return result

    for key in scheduler.reconcile_missing(now, inventory):
        del_handle_torrents(None, key)
    promoted, pending_removals = scheduler.tick(
        now=now,
        can_start=lambda key: DELIVERY is None or not DELIVERY.paused,
        cache_exists=_cache_exists,
        session_known=_session_known,
    )
    if DELIVERY is not None and DELIVERY.token:
        DELIVERY.enqueue_claims(promoted, now)
    else:
        for info_hash in promoted:
            _start_sniff_acquisition(info_hash)

    # Two-phase timeout removal: remove the handle from the session and
    # tracking maps, then ack to the scheduler so it can release the slot.
    # If remove_torrent fails, we keep the candidate in PENDING_REMOVAL
    # and retry on the next loop iteration; this preserves the concurrency
    # bound even when libtorrent refuses the removal.
    for info_hash, handle in pending_removals:
        removal_succeeded = False
        if handle is not None and handle.is_valid():
            try:
                SESSION.remove_torrent(handle)
                removal_succeeded = True
            except Exception as e:
                # Redact info hash from log to preserve sniff-path logging policy.
                logging.warning(
                    "failed to remove timed-out handle: %s; "
                    "will retry on next loop",
                    e,
                )
        else:
            # Handle already invalid / None: treat removal as succeeded.
            removal_succeeded = True

        if removal_succeeded:
            try:
                del TORRENTS[info_hash]
            except KeyError:
                pass
            if LIVE_HANDLES is not None:
                LIVE_HANDLES.discard(info_hash)
            scheduler.ack_handle_removed(info_hash, now=now)

    # Retry late-handle removals that previously failed. The deque is
    # bounded by MAX_LATE_HANDLE_RETRIES (currently 64); when full, the
    # oldest entry is dropped automatically. This bounds memory under
    # sustained removal failures. Entries are NOT dropped after a fixed
    # attempt count: we keep retrying until success or until the deque
    # itself overflows. Under normal operation, removal failures are
    # transient and succeed on retry; permanent failures are bounded by
    # the deque size and do not block the alert loop.
    #
    # Build a new deque to preserve attempt counts while removing
    # succeeded entries.
    remaining_retries = deque(maxlen=LATE_HANDLE_REMOVAL_RETRIES.maxlen)
    for handle, info_hash, attempts in LATE_HANDLE_REMOVAL_RETRIES:
        removal_succeeded = False
        if handle is not None and handle.is_valid():
            try:
                SESSION.remove_torrent(handle)
                removal_succeeded = True
            except Exception:
                # Removal failed; keep the entry for next iteration.
                # Redact info hash from log to preserve sniff-path
                # logging policy (no per-hash logging).
                if attempts == 0:
                    # Log once on first failure; subsequent failures are
                    # silent to avoid log spam.
                    logging.warning(
                        "late handle removal failed; will retry on next loop"
                    )
        else:
            # Handle invalid or None: treat as succeeded (nothing to remove).
            removal_succeeded = True
        if removal_succeeded:
            try:
                del TORRENTS[info_hash]
            except KeyError:
                pass
            if LIVE_HANDLES is not None:
                LIVE_HANDLES.discard(info_hash)
        else:
            remaining_retries.append((handle, info_hash, attempts + 1))
    LATE_HANDLE_REMOVAL_RETRIES.clear()
    LATE_HANDLE_REMOVAL_RETRIES.extend(remaining_retries)

    snapshot = scheduler.maybe_emit_diagnostics(now=now)
    if snapshot:
        storage = STORAGE_METRICS.consume(with_cohorts=DELIVERY is not None)
        logging.info("sniff-storage %s", " ".join(f"{k}={v}" for k, v in storage.items() if k != "cohorts"))
        if HISTORY is not None:
            busy = (snapshot["queued"] >= scheduler.config.max_queue_size*.8
                    or HISTORY.commands.qsize() >= HISTORY.commands.maxsize*.8
                    or (DELIVERY is not None and DELIVERY.paused))
            HISTORY.submit("window", storage, snapshot, busy, control=True)



def alert_handle():
    global ALIVE
    global ALERTS_LOG

    ALIVE = True
    ALERTS_LOG = deque(maxlen=20)
    next_render = 0.0
    next_status_update = 0.0

    while ALIVE and not STOP_REQUESTED.is_set():
        now = time.monotonic()
        if not workers.healthy(now):
            logging.error("worker unhealthy, draining process for restart")
            break
        if now >= next_render:
            check_status()
            next_render = now + STATUS_RENDER_INTERVAL

        handle_alerts()
        if SAMPLER is not None:
            history_call(SAMPLER.tick, SESSION, now)

        if MANAGEMENT_DISPATCHER:
            MANAGEMENT_DISPATCHER.drain()
        _drive_sniff_scheduler(now)
        print_alerts_log()

        c = CONSOLE.sleep_and_input(0.5)
        check_console(c)

        if now >= next_status_update:
            # 请求状态更新，用于 state_update_alert
            SESSION.post_torrent_updates()
            next_status_update = now + STATUS_UPDATE_INTERVAL

    # 退出时保存 resume data
    SESSION.pause()
    handles_to_save = {}
    for info_hash, handle in list(LIVE_HANDLES.items()):
        if not handle or not handle.is_valid():
            # Handle invalid / None (already removed from session): drop it now
            # so it doesn't block the drain loop below.
            try:
                del TORRENTS[info_hash]
            except KeyError:
                pass
            LIVE_HANDLES.discard(info_hash)
            continue
        try:
            if not handle.status().has_metadata:
                # No metadata → nothing to resume; drop to avoid blocking exit.
                del_handle_torrents(handle, info_hash)
                continue
        except Exception:
            del_handle_torrents(handle, info_hash)
            continue
        handles_to_save[info_hash] = handle

    pending_resume = set()
    for info_hash, handle in handles_to_save.items():
        try:
            handle.save_resume_data()
        except Exception as e:
            logging.error("failed to request resume data: %s", e)
            del_handle_torrents(handle, info_hash)
        else:
            pending_resume.add(info_hash)

    # 等待保存完成
    deadline = time.monotonic() + RESUME_SAVE_TIMEOUT
    while pending_resume and time.monotonic() < deadline:
        alerts = SESSION.pop_alerts()
        for a in alerts:
            if isinstance(a, lt.save_resume_data_alert):
                data = lt.write_resume_data_buf(a.params)
                handle = a.handle
                info_hash = get_handle_info_hash(handle)
                if info_hash in pending_resume:
                    resume_name = handle.status().name or info_hash
                    path = safe_resume_path(resume_name, info_hash)
                    try:
                        with open(path, 'wb') as f:
                            f.write(data)
                    except Exception as e:
                        logging.error("failed to write resume file '%s': %s", path, e)
                    pending_resume.discard(info_hash)
                    del_handle_torrents(handle, info_hash)

            if isinstance(a, lt.save_resume_data_failed_alert):
                handle = a.handle
                info_hash = get_handle_info_hash(handle)
                if info_hash in pending_resume:
                    logging.error('failed to save resume data for %s', handle.status().name)
                    pending_resume.discard(info_hash)
                    del_handle_torrents(handle, info_hash)

        time.sleep(0.5)

    if pending_resume:
        logging.error(
            "timed out waiting for resume data: %s",
            ", ".join(sorted(pending_resume))
        )

    if not wait_for_metadata_jobs():
        logging.error(
            "timed out waiting for %d metadata jobs",
            METADATA_QUEUE.unfinished_tasks
        )


# -------------------- main --------------------

STOP_REQUESTED = threading.Event()


def request_shutdown(signum, frame):
    STOP_REQUESTED.set()


def main():
    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    global OPTIONS
    global SESSION
    global CONSOLE
    global TRACKERS
    global TORRENTS
    global LIVE_HANDLES
    global ENGINE
    global REMOTE_STORAGE_ENDPOINT
    global METADATA_QUEUE
    global MANAGEMENT_DISPATCHER
    global MANAGEMENT_SERVER
    global SNIFF_SCHEDULER

    CONSOLE = get_console()
    OPTIONS, args = parse_option()
    if args:
        OPTIONS.download_mode = 1

    # 确保 save_path 存在
    os.makedirs(OPTIONS.save_path, exist_ok=True)

    # 创建 session（libtorrent 2.x 友好）
    SESSION = lt.session(init_settings())

    # 创建 db engine（仅当启用本地存储）
    if OPTIONS.use_local_storage:
        ENGINE = create_engine("sqlite:///torrents.db", echo=False, future=True)
        Base.metadata.create_all(ENGINE)
    else:
        REMOTE_STORAGE_ENDPOINT = os.getenv("TORRENT_STORAGE_ENDPOINT", "").strip()
        if not REMOTE_STORAGE_ENDPOINT:
            logging.warning("TORRENT_STORAGE_ENDPOINT is required for remote storage")
            sys.exit()

    # 读取 tracker 列表（失败不会中断）
    TRACKERS = read_best_trackers() if OPTIONS.download_mode else []

    # 用 TTL 去重 info_hash，并严格限制 libtorrent session 的 torrent 数量
    TORRENTS = TTLDict(maxsize=MAX_TORRENTS, ttl=TORRENT_TTL)
    LIVE_HANDLES = LiveHandles(maxsize=MAX_TORRENTS)

    instance_id = os.getenv("MANAGEMENT_INSTANCE_ID", "").strip() or socket.gethostname()

    # Wrap the add_torrent callback for management-origin adds. We track
    # a counter per info-hash so handle_alert_add_torrent can distinguish
    # management adds from stale scheduler alerts. The counter increments
    # before add_torrent is called and decrements when the corresponding
    # add_torrent_alert arrives (or if add_torrent fails).
    def _management_add_callback(source):
        # Extract info_hash from source (normalized by management module).
        from management import normalize_source
        _, info_hash = normalize_source(source)
        # Before adding the marker, clear any scheduler COOLDOWN state
        # for this hash. This prevents stale scheduler alerts from being
        # misidentified as management alerts when the scheduler has a
        # historical COOLDOWN candidate. With COOLDOWN cleared, the
        # alert handler sees "no scheduler candidate" and correctly
        # treats the alert as management-origin.
        if info_hash and SNIFF_SCHEDULER is not None:
            SNIFF_SCHEDULER.clear_cooldown_if_present(info_hash)
        if info_hash:
            MANAGEMENT_ORIGIN_ADDS[info_hash] = MANAGEMENT_ORIGIN_ADDS.get(info_hash, 0) + 1
        try:
            accepted = add_torrent(
                source,
                session=SESSION,
                registry=TORRENTS,
                live_handles=LIVE_HANDLES,
                options=OPTIONS,
                trackers=TRACKERS,
            )
        except Exception:
            # add_torrent raised: no alert will arrive, so decrement now.
            if info_hash:
                MANAGEMENT_ORIGIN_ADDS[info_hash] -= 1
                if MANAGEMENT_ORIGIN_ADDS[info_hash] <= 0:
                    del MANAGEMENT_ORIGIN_ADDS[info_hash]
            raise
        if not accepted:
            # add_torrent returned False (duplicate/capacity): no alert
            # will arrive, so decrement now.
            if info_hash:
                MANAGEMENT_ORIGIN_ADDS[info_hash] -= 1
                if MANAGEMENT_ORIGIN_ADDS[info_hash] <= 0:
                    del MANAGEMENT_ORIGIN_ADDS[info_hash]
        return accepted

    management_service = ManagementService(
        SESSION,
        LIVE_HANDLES,
        _management_add_callback,
        instance_id=instance_id,
        mode="download" if OPTIONS.download_mode else "sniff",
        pending_registry=TORRENTS,
    )
    MANAGEMENT_DISPATCHER = CommandDispatcher(management_service)
    management_token = os.getenv("MANAGEMENT_TOKEN", "")
    try:
        MANAGEMENT_SERVER = start_management_server(
            OPTIONS.management_host,
            OPTIONS.management_port,
            management_token,
            OPTIONS.management_allow_remote,
            MANAGEMENT_DISPATCHER,
        )
    except ValueError as exc:
        logging.error("unsafe management configuration: %s", exc)
        raise SystemExit(2) from exc
    except OSError as exc:
        logging.error("management listener failed: %s", exc)
        raise SystemExit(2) from exc
    if MANAGEMENT_SERVER:
        logging.info(
            "management API listening on %s:%d",
            OPTIONS.management_host,
            OPTIONS.management_port,
        )
        atexit.register(MANAGEMENT_SERVER.server_close)

    # 持久化可能包含网络和磁盘 I/O，使用有界队列避免阻塞 alert 消费。
    METADATA_QUEUE = queue.Queue(maxsize=METADATA_QUEUE_SIZE)

    # Sniff-mode scheduler: bounds concurrent metadata acquisitions,
    # retries failures with bounded backoff, and emits periodic
    # diagnostics. Disabled in download mode (the scheduler only governs
    # DHT announce_peer handling).
    if not OPTIONS.download_mode:
        try:
            scheduler_config = config_from_environment()
            scheduler_config.validate()
            SNIFF_SCHEDULER = SniffScheduler(scheduler_config)
            logging.info(
                "sniff scheduler enabled: max_in_flight=%d max_queue=%d "
                "starts_per_sec=%.2f acquisition_timeout=%.0fs",
                scheduler_config.max_concurrent_acquisitions,
                scheduler_config.max_queue_size,
                scheduler_config.max_starts_per_second,
                scheduler_config.acquisition_timeout,
            )
        except ValueError as exc:
            logging.error("invalid sniff scheduler configuration: %s", exc)
            raise SystemExit(2) from exc

    global SAMPLER, HISTORY
    sample_interval = env_int("SNIFF_SAMPLE_INTERVAL", 15)
    if not OPTIONS.download_mode and OPTIONS.enable_dht:
        os.makedirs(TORRENT_DIR, exist_ok=True)
        HISTORY = HistoryWorker(TORRENT_DIR, sample_interval)
        if sample_interval > 0:
            SAMPLER = HISTORY
        atexit.register(HISTORY.close)

    global DELIVERY
    if not OPTIONS.download_mode and not OPTIONS.use_local_storage:
        DELIVERY = Delivery(REMOTE_STORAGE_ENDPOINT, TORRENT_DIR, STORAGE_METRICS)
        DELIVERY.start()
        if SAMPLER and DELIVERY.token and env_int("SNIFF_COORDINATE_REGIONS", 1):
            SAMPLER.regions = RegionClient(DELIVERY)
            workers.start(SAMPLER.regions.run,"regions")

    workers.start(metadata_worker)
    workers.start(cache_cleanup_loop)

    for torrent in args:
        OPTIONS.download_mode = 1
        management_service.mode = "download"
        add_torrent(torrent)

    try:
        alert_handle()
    finally:
        if MANAGEMENT_SERVER:
            MANAGEMENT_SERVER.shutdown()
            MANAGEMENT_SERVER.server_close()
        workers.close()
        if HISTORY:
            if SNIFF_SCHEDULER is not None:
                HISTORY.submit("window", STORAGE_METRICS.consume(with_cohorts=DELIVERY is not None),
                               SNIFF_SCHEDULER.diagnostics.consume(), False, control=True)
            HISTORY.close()
        logging.info("shutdown complete: unfinished_metadata=%d", METADATA_QUEUE.unfinished_tasks)
    if workers.failure.is_set():
        raise SystemExit(1)


if __name__ == '__main__':
    main()
