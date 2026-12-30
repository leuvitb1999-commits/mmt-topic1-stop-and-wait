"""
receiver.py - TCP Server cai dat ben nhan (Receiver) cua giao thuc Stop-and-Wait ARQ.

Chuc nang chinh:
    1. Lang nghe ket noi TCP (mac dinh 127.0.0.1:9000), khoi tao expected_seq = 0.
    2. Kiem tra ma CRC-32: neu loi bit -> ghi log va huy goi (khong gui ACK).
    3. Kiem tra so thu tu:
       - seq == expected_seq: ban giao du lieu len tang ung dung, dao expected_seq ^= 1.
       - seq != expected_seq: phat hien goi trung -> bo qua du lieu, van gui lai ACK(seq).
    4. Gia lap kenh nguoc: tre lan truyen t_p (+ jitter neu co) va mat goi ACK ngau nhien/thu cong.
    5. Khi nhan goi FIN: gui ACK xac nhan va ket thuc phien.

Chay doc lap tu Terminal:
    python receiver.py --port 9000 --tp 0.010 --p-loss-ack 0.0
"""

from __future__ import annotations

import argparse
import errno
import os
import random
import socket
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Callable

from protocol import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    DEFAULT_TP,
    TYPE_ACK,
    TYPE_DATA,
    TYPE_FIN,
    DelayedSender,
    FrameReader,
    format_payload_preview,
    high_res_timer,
    pack_pkt,
    unpack_pkt,
)


@dataclass
class ReceiverStats:
    """Thong ke ket qua phia ben nhan."""

    delivered_messages: list[bytes] = field(default_factory=list)
    total_received: int = 0
    corrupted_packets: int = 0
    duplicate_packets: int = 0
    acks_sent: int = 0
    acks_dropped: int = 0


def run_receiver(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    tp: float = DEFAULT_TP,
    jitter: float = 0.0,
    p_loss_ack: float = 0.0,
    seed: int | None = None,
    drop_ack_once_for_labels: set[str] | None = None,
    output_file: str | None = None,
    verbose: bool = True,
    start_time: float | None = None,
    log_fn: Callable[[str], None] | None = None,
    ready_event: threading.Event | None = None,
    stop_event: threading.Event | None = None,
    idle_timeout: float = 15.0,
) -> ReceiverStats:
    """Chay vong lap Receiver Stop-and-Wait tren ket noi TCP.

    Args:
        host: Dia chi IP lang nghe (mac dinh 127.0.0.1).
        port: Cong TCP (mac dinh 9000).
        tp: Tre lan truyen kenh nguoc (giay, mac dinh 10 ms).
        jitter: Bien do bien thien tre kenh nguoc (+/- jitter giay).
        p_loss_ack: Xac suat mat goi ACK ngau nhien [0.0, 1.0].
        seed: Hat giong ngau nhien de tai lap thi nghiem.
        drop_ack_once_for_labels: Tap nhan goi tin se chu dong lam mat ACK o lan dau
            (dung cho Test 1).
        output_file: Duong dan file ghi du lieu nhan duoc (tuy chon).
        verbose: In nhat ky thoi gian thuc ra man hinh.
        start_time: Moc thoi gian chung (perf_counter) de dong bo log voi Sender.
        log_fn: Ham ghi log tuy chinh (mac dinh print).
        ready_event: Su kien bao hieu socket da bind xong (dung trong da luong).
        stop_event: Su kien dung khan cap tu ben ngoai.
        idle_timeout: Thoi gian cho toi da khi khong nhan them goi nao (giay).

    Returns:
        Doi tuong ReceiverStats chua danh sach goi ban giao va cac bo dem.
    """
    rng = random.Random(seed)
    stats = ReceiverStats()
    expected_seq = 0
    drop_labels = set(drop_ack_once_for_labels or ())
    t0 = start_time if start_time is not None else time.perf_counter()
    emit = log_fn if log_fn is not None else print

    def log(source: str, msg: str) -> None:
        if verbose:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            emit(f"[{elapsed_ms:6.1f} ms] {source:<8}: {msg}")

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # Windows: SO_REUSEADDR cho phep hai Receiver chung cong nen khong dat
    if os.name != "nt":
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(1)
    server.settimeout(0.5)

    last_activity = time.perf_counter()

    if ready_event is not None:
        ready_event.set()
    else:
        log("Receiver", f"Dang lang nghe TCP tren {host}:{port} (expected_seq=0)...")

    def should_stop() -> bool:
        if stop_event is not None and stop_event.is_set():
            return True
        if time.perf_counter() - last_activity > idle_timeout:
            log("Receiver", "Het thoi gian cho goi tin -> Tu dong dung.")
            return True
        return False

    sock: socket.socket | None = None
    channel: DelayedSender | None = None
    try:
        while sock is None and not should_stop():
            try:
                sock, peer = server.accept()
            except socket.timeout:
                continue

        if sock is not None:
            sock.settimeout(None)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            reader = FrameReader(sock)
            channel = DelayedSender(sock)
            last_activity = time.perf_counter()
            if ready_event is None:
                log("Receiver", f"Sender {peer[0]}:{peer[1]} da ket noi")

        while sock is not None and not should_stop():
            try:
                raw = reader.read_frame(0.5)
            except ConnectionError:
                log("Receiver", "Sender da dong ket noi -> Dung.")
                break
            if raw is None:
                continue

            last_activity = time.perf_counter()
            stats.total_received += 1
            seq, pkt_type, payload, is_valid = unpack_pkt(raw)

            # Buoc 3: Kiem tra loi bit bang CRC-32
            if not is_valid:
                stats.corrupted_packets += 1
                log(
                    "Receiver",
                    f"Nhan goi seq={seq} BI LOI CHECKSUM -> Huy goi (khong gui ACK)",
                )
                continue

            # Buoc 2: Xu ly goi FIN ket thuc phien
            if pkt_type == TYPE_FIN:
                channel.flush()
                channel.send_now(pack_pkt(seq, TYPE_ACK))
                stats.acks_sent += 1
                if ready_event is None:
                    log("Receiver", f"Nhan FIN seq={seq} -> Gui ACK_{seq} va ket thuc.")
                # Cho Sender dong ket noi truoc de khong mat ACK cua FIN
                try:
                    reader.read_frame(1.0)
                except ConnectionError:
                    pass
                break

            if pkt_type != TYPE_DATA:
                continue

            label = format_payload_preview(payload)

            # Buoc 4: Kiem tra so thu tu luan phien 1 bit
            if seq == expected_seq:
                stats.delivered_messages.append(payload)
                log(
                    "Receiver",
                    f"Nhan dung DATA seq={seq} ('{label}') -> Ban giao tang ung dung",
                )
                expected_seq ^= 1
            else:
                stats.duplicate_packets += 1
                log(
                    "Receiver",
                    f"Phat hien goi TRUNG seq={seq} -> Bo qua du lieu, gui lai ACK_{seq}",
                )

            # Buoc 5: Gia lap kenh nguoc (mat ACK thu cong hoac ngau nhien)
            drop_this_ack = False
            if label in drop_labels:
                drop_labels.remove(label)
                drop_this_ack = True
            elif p_loss_ack > 0.0 and rng.random() < p_loss_ack:
                drop_this_ack = True

            if drop_this_ack:
                stats.acks_dropped += 1
                log("Channel", f"*** MAT GOI ACK_{seq} tren duong truyen ***")
                continue

            delay = max(0.0, tp + (rng.uniform(-jitter, jitter) if jitter > 0 else 0.0))
            ack_pkt = pack_pkt(seq, TYPE_ACK)
            channel.send_after(delay, ack_pkt)
            stats.acks_sent += 1
    finally:
        if channel is not None:
            channel.close()
        if sock is not None:
            sock.close()
        server.close()

    # Ghi file dau ra neu nguoi dung chi dinh
    if output_file is not None:
        with open(output_file, "wb") as f:
            for msg in stats.delivered_messages:
                f.write(msg)

    return stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stop-and-Wait ARQ Receiver (TCP Server)"
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help="Dia chi IP bind (mac dinh: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Cong TCP (mac dinh: 9000)")
    parser.add_argument("--tp", type=float, default=DEFAULT_TP, help="Tre lan truyen 1 chieu tinh bang giay (mac dinh: 0.010)")
    parser.add_argument("--jitter", type=float, default=0.0, help="Bien thien tre +/- giay (mac dinh: 0.0)")
    parser.add_argument("--p-loss-ack", type=float, default=0.0, help="Xac suat mat ACK (0.0 - 1.0)")
    parser.add_argument("--seed", type=int, default=None, help="Seed ngau nhien")
    parser.add_argument("--output", default=None, help="File luu du lieu nhan duoc (tuy chon)")
    parser.add_argument("--idle-timeout", type=float, default=60.0, help="Thoi gian cho toi da khong co goi (giay)")
    parser.add_argument("--quiet", action="store_true", help="Tat log chi tiet tung goi")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        with high_res_timer():
            stats = run_receiver(
                host=args.host,
                port=args.port,
                tp=args.tp,
                jitter=args.jitter,
                p_loss_ack=args.p_loss_ack,
                seed=args.seed,
                output_file=args.output,
                verbose=not args.quiet,
                idle_timeout=args.idle_timeout,
            )
    except OSError as exc:
        if exc.errno != errno.EADDRINUSE:
            raise
        sys.exit(
            f"[Loi] Cong TCP {args.port} dang duoc su dung. "
            "Hay tat Receiver cu hoac chon --port khac."
        )

    print("\n=== TONG KET RECEIVER ===")
    print(f"Goi ban giao hop le : {len(stats.delivered_messages)}")
    print(f"Goi bi loi checksum : {stats.corrupted_packets}")
    print(f"Goi trung da loai bo: {stats.duplicate_packets}")
    print(f"ACK da gui / bi mat : {stats.acks_sent} / {stats.acks_dropped}")


if __name__ == "__main__":
    main()
