"""
protocol.py - Dinh nghia khung goi tin 8 byte va cac tien ich dung chung
cho giao thuc Stop-and-Wait ARQ tren nen ket noi TCP.

Cau truc header co dinh 8 byte (thu tu byte mang - Big Endian, "!BBIH"):
    - seq         (1 byte, uint8)  : So thu tu luan phien 0 hoac 1
    - pkt_type    (1 byte, uint8)  : 0 = DATA, 1 = ACK, 2 = FIN
    - crc32       (4 byte, uint32) : Ma kiem tra CRC-32 tren header + payload
    - payload_len (2 byte, uint16) : Do dai thuc cua du lieu tai (0 - 1000 byte)
"""

from __future__ import annotations

import ctypes
import os
import select
import socket
import struct
import threading
import time
import zlib
from collections import deque
from contextlib import contextmanager
from typing import Iterator

# Dinh dang header co dinh 8 byte theo thu tu byte mang
HEADER_FORMAT = "!BBIH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 8 bytes

# Hang so loai goi tin
TYPE_DATA = 0
TYPE_ACK = 1
TYPE_FIN = 2

TYPE_NAMES = {
    TYPE_DATA: "DATA",
    TYPE_ACK: "ACK",
    TYPE_FIN: "FIN",
}

# Tham so mac dinh theo kich ban & bao cao Topic 1
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9000
DEFAULT_PAYLOAD_SIZE = 1000       # L = 1000 byte = 8000 bit
MAX_PAYLOAD_SIZE = 1000           # Gioi han cua truong payload_len (0 - 1000 byte)
DEFAULT_LINK_CAPACITY_BPS = 1_000_000  # C = 1 Mbps
DEFAULT_TS = 0.008                # t_s = L / C = 8 ms
DEFAULT_TP = 0.010                # t_p = 10 ms moi chieu (RTT = 20 ms)
DEFAULT_RTO = 0.050               # RTO = 50 ms
RECV_BUFFER = 65536               # So byte toi da moi lan recv()


def transmission_time(
    payload_size: int, capacity_bps: float = DEFAULT_LINK_CAPACITY_BPS
) -> float:
    """Thoi gian phat goi t_s = L / C (giay) voi L la so byte du lieu tai."""
    return payload_size * 8 / capacity_bps


def pkt_type_name(pkt_type: int) -> str:
    """Tra ve ten doc duoc cua loai goi tin."""
    return TYPE_NAMES.get(pkt_type, f"UNKNOWN({pkt_type})")


def compute_crc32(seq: int, pkt_type: int, payload: bytes) -> int:
    """Tinh ma kiem tra CRC-32 bao phu ca truong header (tru crc32) va payload."""
    header_without_crc = struct.pack(HEADER_FORMAT, seq, pkt_type, 0, len(payload))
    return zlib.crc32(header_without_crc + payload) & 0xFFFFFFFF


def pack_pkt(seq: int, pkt_type: int, payload: bytes = b"") -> bytes:
    """Dong goi header 8 byte kem du lieu tai thanh chuoi byte truyen qua TCP.

    Args:
        seq: So thu tu 1 bit (0 hoac 1).
        pkt_type: Loai goi tin (TYPE_DATA, TYPE_ACK, TYPE_FIN).
        payload: Du lieu tai dang bytes (mac dinh rong cho ACK/FIN).

    Returns:
        Chuoi bytes hoan chinh gom 8 byte header + payload.
    """
    if seq not in (0, 1):
        raise ValueError(f"seq phai la 0 hoac 1, nhan duoc: {seq}")
    if pkt_type not in TYPE_NAMES:
        raise ValueError(f"pkt_type khong hop le: {pkt_type}")
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError(
            f"payload qua lon: {len(payload)} byte (toi da {MAX_PAYLOAD_SIZE})"
        )

    crc = compute_crc32(seq, pkt_type, payload)
    header = struct.pack(HEADER_FORMAT, seq, pkt_type, crc, len(payload))
    return header + payload


def unpack_pkt(raw: bytes) -> tuple[int, int, bytes, bool]:
    """Giai goi mot khung nhan duoc va kiem tra tinh toan ven CRC-32.

    Args:
        raw: Mot khung do FrameReader tra ve.

    Returns:
        Bo 4 gia tri (seq, pkt_type, payload, is_valid).
    """
    if len(raw) < HEADER_SIZE:
        return 0, 0, b"", False

    seq, pkt_type, recv_crc, payload_len = struct.unpack(
        HEADER_FORMAT, raw[:HEADER_SIZE]
    )
    payload = raw[HEADER_SIZE : HEADER_SIZE + payload_len]

    # Kiem tra do dai thuc, gia tri truong hop le va ma CRC-32
    length_ok = len(raw) == HEADER_SIZE + payload_len
    fields_ok = (seq in (0, 1)) and (pkt_type in TYPE_NAMES)
    if not (length_ok and fields_ok):
        return seq, pkt_type, payload, False

    expected_crc = compute_crc32(seq, pkt_type, payload)
    is_valid = recv_crc == expected_crc
    return seq, pkt_type, payload, is_valid


def corrupt_packet(raw: bytes, byte_index: int | None = None) -> bytes:
    """Dao 1 bit trong goi tin de mo phong loi bit tren duong truyen."""
    if not raw:
        return raw
    buf = bytearray(raw)
    if byte_index is None:
        # Uu tien dao bit trong payload neu co, giu nguyen truong seq de log ro rang
        idx = HEADER_SIZE if len(buf) > HEADER_SIZE else len(buf) - 1
    else:
        idx = max(0, min(byte_index, len(buf) - 1))
    buf[idx] ^= 0x01
    return bytes(buf)


def format_payload_preview(payload: bytes, max_len: int = 24) -> str:
    """Trich xuat chuoi mo ta ngan gon tu payload (ho tro payload dem padding)."""
    cleaned = payload.rstrip(b"\x00")
    try:
        text = cleaned.decode("utf-8")
    except UnicodeDecodeError:
        text = repr(cleaned[:max_len])
    if len(text) > max_len:
        text = text[: max_len - 3] + "..."
    return text


def make_fixed_payload(label: str, size: int = DEFAULT_PAYLOAD_SIZE) -> bytes:
    """Tao payload kich thuoc co dinh L byte chua nhan de kiem chung thu tu."""
    encoded = label.encode("utf-8")
    if len(encoded) >= size:
        return encoded[:size]
    return encoded + b"\x00" * (size - len(encoded))


@contextmanager
def high_res_timer() -> Iterator[None]:
    """Kich hoat do phan giai bo dinh thoi 1 ms tren Windows de mo phong
    chinh xac cac moc thoi gian 8 ms, 10 ms, 15 ms, 30 ms.
    """
    if os.name == "nt":
        winmm = ctypes.windll.winmm
        winmm.timeBeginPeriod(1)
        try:
            yield
        finally:
            winmm.timeEndPeriod(1)
    else:
        yield


def precise_sleep(duration: float) -> None:
    """Ngu chinh xac toi muc mili-giay bang ket hop sleep va perf_counter."""
    if duration <= 0:
        return
    target = time.perf_counter() + duration
    while True:
        remaining = target - time.perf_counter()
        if remaining <= 0:
            break
        if remaining > 0.0025:
            time.sleep(remaining - 0.002)
        else:
            # Spin-wait ngan (< 2.5 ms) de tranh vuot nguong lap lich cua OS
            pass


class FrameReader:
    """Tach tung khung (8 byte header + payload) tu dong byte cua ket noi TCP.

    TCP khong giu ranh gioi goi: mot lan recv() co the tra ve nua khung hoac
    nhieu khung dinh lien. Lop nay gom du byte theo truong payload_len roi moi
    tra ve. Phan nhan do dang van nam trong bo dem khi het thoi gian cho.
    """

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()

    def read_frame(self, timeout: float) -> bytes | None:
        """Tra ve mot khung hoan chinh, hoac None neu het timeout (giay).

        Raises:
            ConnectionError: Ben kia da dong ket noi.
        """
        deadline = time.perf_counter() + timeout
        while True:
            if len(self._buf) >= HEADER_SIZE:
                size = HEADER_SIZE + struct.unpack(
                    HEADER_FORMAT, self._buf[:HEADER_SIZE]
                )[3]
                if len(self._buf) >= size:
                    frame = bytes(self._buf[:size])
                    del self._buf[:size]
                    return frame
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                return None
            # Dung select thay cho settimeout de khong anh huong toi luong gui
            if not select.select([self._sock], [], [], remaining)[0]:
                return None
            chunk = self._sock.recv(RECV_BUFFER)
            if not chunk:
                raise ConnectionError("Ben kia da dong ket noi TCP")
            self._buf += chunk


class DelayedSender:
    """Bo gia lap tre lan truyen (propagation delay t_p) bat dong bo.

    Cho phep goi tin di chuyen tren duong truyen trong thoi gian t_p trong khi
    Sender da bat dau dem bo dinh thoi RTO ngay sau khi phat xong goi tin (t_s).
    Dieu nay phan anh dung ban chat vat ly cua mang va tai hien chinh xac hien
    tuong truyen trung khi RTO < RTT.

    Duong truyen giu dung thu tu (FIFO) nhu mot lien ket that: goi gui sau
    khong bao gio den truoc goi gui truoc, ke ca khi tre dao dong.
    """

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._queue: deque[tuple[float, bytes]] = deque()
        self._last_deliver_at = 0.0
        self._busy = False
        self._cond = threading.Condition()
        self._send_lock = threading.Lock()
        self._closed = False
        self._thread = threading.Thread(
            target=self._worker, name="DelayedSender", daemon=True
        )
        self._thread.start()

    def send_after(self, delay: float, data: bytes) -> None:
        """Dat lich gui khung sau khoang tre delay (giay)."""
        deliver_at = time.perf_counter() + max(0.0, delay)
        with self._cond:
            if self._closed:
                return
            self._last_deliver_at = max(deliver_at, self._last_deliver_at)
            self._queue.append((self._last_deliver_at, data))
            self._cond.notify()

    def send_now(self, data: bytes) -> None:
        """Gui ngay mot khung (khong gia lap tre)."""
        try:
            with self._send_lock:
                self._sock.sendall(data)
        except OSError:
            # Ket noi co the da dong khi ket thuc phien
            pass

    def _worker(self) -> None:
        while True:
            with self._cond:
                while not self._queue and not self._closed:
                    self._cond.wait()
                if self._closed:
                    return
                deliver_at, data = self._queue.popleft()
                self._busy = True

            precise_sleep(deliver_at - time.perf_counter())
            self.send_now(data)
            with self._cond:
                self._busy = False

    def flush(self, timeout: float = 1.0) -> None:
        """Cho tat ca cac goi dang tren duong truyen duoc gui di."""
        deadline = time.perf_counter() + timeout
        while time.perf_counter() < deadline:
            with self._cond:
                if not self._queue and not self._busy:
                    return
            time.sleep(0.002)

    def close(self) -> None:
        """Dong luong gia lap tre."""
        with self._cond:
            self._closed = True
            self._queue.clear()
            self._cond.notify_all()
        self._thread.join(timeout=1.0)
