"""
sender.py - TCP Client cai dat ben gui (Sender) cua giao thuc Stop-and-Wait ARQ.

Chuc nang chinh:
    1. Mo ket noi TCP toi Receiver, khoi tao seq = 0, cau hinh t_s, t_p, P_e, RTO va bo dem thong ke.
    2. Voi tung goi du lieu:
       - Dong goi pack_pkt(seq, TYPE_DATA, payload).
       - Ngu t_s de mo phong thoi gian phat goi L / C.
       - Mo phong kenh chieu di: mat goi DATA (ngau nhien/thu cong), loi dao bit,
         hoac gui goi sang Receiver sau tre lan truyen t_p (+ jitter).
       - Dat bo dinh thoi RTO va cho ACK hop le co ack_seq == seq.
       - Neu het gio (socket.timeout): tang bo dem truyen lai (phan loai do mat DATA,
         mat ACK hay truyen trung do RTO < RTT) va gui lai goi hien tai.
    3. Gui goi FIN ket thuc phien va tinh Goodput (kbps), hieu suat kenh U (%).

Chay doc lap tu Terminal (sau khi chay receiver.py o Terminal 1):
    python sender.py --port 9000 --packets 20 --p-loss 0.1 --rto 0.050
"""

from __future__ import annotations

import argparse
import random
import socket
import sys
import time
from dataclasses import dataclass
from typing import Callable

from protocol import (
    DEFAULT_HOST,
    DEFAULT_PAYLOAD_SIZE,
    DEFAULT_PORT,
    DEFAULT_RTO,
    DEFAULT_TP,
    MAX_PAYLOAD_SIZE,
    TYPE_ACK,
    TYPE_DATA,
    TYPE_FIN,
    DelayedSender,
    FrameReader,
    corrupt_packet,
    format_payload_preview,
    high_res_timer,
    make_fixed_payload,
    pack_pkt,
    precise_sleep,
    transmission_time,
    unpack_pkt,
)


@dataclass
class SenderStats:
    """Thong ke hieu nang phia ben gui."""

    num_packets: int
    payload_size_bytes: int
    total_sent: int
    retransmissions: int
    loss_retrans: int       # DATA bi mat hoac loi bit
    ack_loss_retrans: int   # DATA da toi nhung ACK bi mat
    spurious_retrans: int   # ACK ve tre hon RTO (RTO < RTT)
    elapsed_sec: float
    goodput_kbps: float
    utilization: float

    @property
    def avg_transmissions(self) -> float:
        return self.total_sent / self.num_packets if self.num_packets > 0 else 0.0


def run_sender(
    messages: list[bytes],
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    ts: float | None = None,
    tp: float = DEFAULT_TP,
    jitter: float = 0.0,
    p_loss_data: float = 0.0,
    rto: float = DEFAULT_RTO,
    seed: int | None = None,
    drop_data_once_for_labels: set[str] | None = None,
    corrupt_data_once_for_labels: set[str] | None = None,
    verbose: bool = True,
    start_time: float | None = None,
    log_fn: Callable[[str], None] | None = None,
    max_retries_per_packet: int = 50,
) -> SenderStats:
    """Chay phien truyen Stop-and-Wait tu Sender toi Receiver qua TCP.

    Args:
        messages: Danh sach payload (bytes) can truyen tuan tu.
        host: Dia chi IP cua Receiver (mac dinh 127.0.0.1).
        port: Cong TCP cua Receiver (mac dinh 9000).
        ts: Thoi gian phat goi (giay). None = tu tinh L / C theo kich thuoc tung goi.
        tp: Tre lan truyen 1 chieu (giay, mac dinh 10 ms).
        jitter: Bien do bien thien tre 1 chieu (+/- jitter giay).
        p_loss_data: Xac suat mat goi DATA tren kenh chieu di [0.0, 1.0].
        rto: Thoi gian cho truyen lai (giay, mac dinh 50 ms).
        seed: Hat giong ngau nhien de tai lap chuoi mat goi.
        drop_data_once_for_labels: Tap nhan goi tin chu dong lam mat DATA o lan gui dau.
        corrupt_data_once_for_labels: Tap nhan goi tin chu dong dao bit o lan gui dau.
        verbose: In nhat ky thoi gian thuc ra man hinh.
        start_time: Moc thoi gian chung (perf_counter) de dong bo log voi Receiver.
        log_fn: Ham ghi log tuy chinh (mac dinh print).
        max_retries_per_packet: Gioi han so lan truyen lai cho moi goi de tranh treo vo han.

    Returns:
        Doi tuong SenderStats chua cac chi so do luong (Goodput, U, N_bar, ...).
    """
    rng = random.Random(seed)
    drop_labels = set(drop_data_once_for_labels or ())
    corrupt_labels = set(corrupt_data_once_for_labels or ())

    t0 = start_time if start_time is not None else time.perf_counter()
    emit = log_fn if log_fn is not None else print

    def log(source: str, msg: str) -> None:
        if verbose:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            emit(f"[{elapsed_ms:6.1f} ms] {source:<8}: {msg}")

    sock = socket.create_connection((host, port), timeout=5.0)
    sock.settimeout(None)
    # Tat thuat toan Nagle de khung ACK 8 byte khong bi TCP giu lai
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    reader = FrameReader(sock)
    channel = DelayedSender(sock)

    seq = 0
    total_sent = 0
    retransmissions = 0
    loss_retrans = 0
    ack_loss_retrans = 0
    spurious_retrans = 0

    # Neu RTO >= RTT lon nhat thi ACK luon ve kip; khi do het gio du DATA da toi
    # dich nghia la ACK bi mat, khong phai do RTO qua nho.
    ack_always_in_time = rto >= 2.0 * (tp + jitter)
    tx_times = [ts if ts is not None else transmission_time(len(m)) for m in messages]

    transfer_start = time.perf_counter()

    try:
        for payload, tx_time in zip(messages, tx_times):
            label = format_payload_preview(payload)
            pkt = pack_pkt(seq, TYPE_DATA, payload)
            attempt = 0

            while True:
                attempt += 1
                total_sent += 1

                if attempt == 1:
                    log("Sender", f"Gui DATA seq={seq} ('{label}') [lan {attempt}]")

                # Buoc 2a: Mo phong thoi gian phat goi t_s = L / C
                precise_sleep(tx_time)

                # Buoc 2b: Mo phong kenh chieu di (mat goi / loi bit / gui binh thuong)
                dropped_on_wire = False
                corrupted_on_wire = False

                if label in drop_labels:
                    drop_labels.remove(label)
                    dropped_on_wire = True
                elif label in corrupt_labels:
                    corrupt_labels.remove(label)
                    corrupted_on_wire = True
                elif p_loss_data > 0.0 and rng.random() < p_loss_data:
                    dropped_on_wire = True

                if dropped_on_wire:
                    log("Channel", f"*** MAT GOI DATA seq={seq} tren duong truyen ***")
                else:
                    delay = max(
                        0.0,
                        tp + (rng.uniform(-jitter, jitter) if jitter > 0 else 0.0),
                    )
                    if corrupted_on_wire:
                        log(
                            "Channel",
                            f"*** LOI BIT trong DATA seq={seq} tren duong truyen ***",
                        )
                        channel.send_after(delay, corrupt_packet(pkt))
                    else:
                        channel.send_after(delay, pkt)

                # Buoc 2c: Khoi dong bo dinh thoi RTO va cho ACK hop le
                deadline = time.perf_counter() + rto
                ack_received = False

                while True:
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        break
                    try:
                        raw_ack = reader.read_frame(remaining)
                    except ConnectionError as exc:
                        raise RuntimeError("Mat ket noi TCP toi Receiver") from exc
                    if raw_ack is None:
                        break

                    ack_seq, ack_type, _, is_valid = unpack_pkt(raw_ack)
                    if is_valid and ack_type == TYPE_ACK and ack_seq == seq:
                        log(
                            "Sender",
                            f"Nhan ACK_{ack_seq} hop le -> Chuyen sang goi tiep theo",
                        )
                        ack_received = True
                        break
                    # Bo qua ACK cu (stale ACK) hoac goi loi, tiep tuc cho den het RTO

                if ack_received:
                    seq ^= 1
                    break

                # Buoc 2d: Het thoi gian cho RTO -> Truyen lai
                retransmissions += 1
                if dropped_on_wire or corrupted_on_wire:
                    loss_retrans += 1
                elif ack_always_in_time:
                    ack_loss_retrans += 1
                else:
                    spurious_retrans += 1

                log(
                    "Sender",
                    f"HET THOI GIAN CHO (t_timeout = {rto * 1000:.0f} ms) -> Truyen lai seq={seq}",
                )

                if attempt > max_retries_per_packet:
                    raise RuntimeError(
                        f"Vuot qua so lan truyen lai toi da ({max_retries_per_packet}) cho goi '{label}'"
                    )

        transfer_end = time.perf_counter()

        # Buoc 3: Gui goi FIN ket thuc phien
        fin_pkt = pack_pkt(seq, TYPE_FIN)
        fin_acked = False
        channel.flush()
        for _ in range(5):
            channel.send_now(fin_pkt)
            fin_deadline = time.perf_counter() + 0.2
            while True:
                remaining = fin_deadline - time.perf_counter()
                if remaining <= 0:
                    break
                try:
                    raw_ack = reader.read_frame(remaining)
                except ConnectionError:
                    fin_acked = True  # Receiver da dong ket noi
                    break
                if raw_ack is None:
                    break
                ack_seq, ack_type, _, is_valid = unpack_pkt(raw_ack)
                if is_valid and ack_type == TYPE_ACK and ack_seq == seq:
                    fin_acked = True
                    break
            if fin_acked:
                break
    finally:
        channel.close()
        sock.close()

    elapsed = max(transfer_end - transfer_start, 1e-9)
    n_pkts = len(messages)
    total_payload_bytes = sum(len(m) for m in messages)
    avg_payload_bytes = (
        total_payload_bytes // n_pkts if n_pkts > 0 else DEFAULT_PAYLOAD_SIZE
    )
    goodput_kbps = (total_payload_bytes * 8.0) / elapsed / 1000.0
    utilization = sum(tx_times) / elapsed

    return SenderStats(
        num_packets=n_pkts,
        payload_size_bytes=avg_payload_bytes,
        total_sent=total_sent,
        retransmissions=retransmissions,
        loss_retrans=loss_retrans,
        ack_loss_retrans=ack_loss_retrans,
        spurious_retrans=spurious_retrans,
        elapsed_sec=elapsed,
        goodput_kbps=goodput_kbps,
        utilization=utilization,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stop-and-Wait ARQ Sender (TCP Client)"
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help="Dia chi IP Receiver (mac dinh: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Cong TCP Receiver (mac dinh: 9000)")
    parser.add_argument("--packets", type=int, default=20, help="So luong goi tin can gui (mac dinh: 20)")
    parser.add_argument("--payload-size", type=int, default=DEFAULT_PAYLOAD_SIZE, help=f"Kich thuoc moi goi (1 - {MAX_PAYLOAD_SIZE} byte, mac dinh: 1000)")
    parser.add_argument("--ts", type=float, default=None, help="Thoi gian phat goi t_s (giay, mac dinh: tu tinh L / C voi C = 1 Mbps)")
    parser.add_argument("--tp", type=float, default=DEFAULT_TP, help="Tre lan truyen 1 chieu t_p (giay, mac dinh: 0.010)")
    parser.add_argument("--jitter", type=float, default=0.0, help="Bien thien tre +/- giay (mac dinh: 0.0)")
    parser.add_argument("--p-loss", type=float, default=0.1, help="Xac suat mat goi DATA P_e (mac dinh: 0.1)")
    parser.add_argument("--rto", type=float, default=DEFAULT_RTO, help="Thoi gian cho truyen lai RTO (giay, mac dinh: 0.050)")
    parser.add_argument("--seed", type=int, default=20213850, help="Seed ngau nhien (mac dinh: 20213850)")
    parser.add_argument("--quiet", action="store_true", help="Tat log chi tiet tung goi")
    args = parser.parse_args()
    if not 1 <= args.payload_size <= MAX_PAYLOAD_SIZE:
        parser.error(f"--payload-size phai tu 1 den {MAX_PAYLOAD_SIZE} byte")
    return args


def main() -> None:
    args = parse_args()
    messages = [
        make_fixed_payload(f"MSG_{i}", size=args.payload_size)
        for i in range(args.packets)
    ]

    try:
        with high_res_timer():
            stats = run_sender(
                messages=messages,
                host=args.host,
                port=args.port,
                ts=args.ts,
                tp=args.tp,
                jitter=args.jitter,
                p_loss_data=args.p_loss,
                rto=args.rto,
                seed=args.seed,
                verbose=not args.quiet,
            )
    except OSError as exc:
        sys.exit(f"[Loi] Khong ket noi duoc toi Receiver ({exc}). Hay chay receiver.py truoc, cong {args.port}.")
    except RuntimeError as exc:
        sys.exit(f"[Loi] {exc}. Kiem tra receiver.py da chay tren cong {args.port} chua.")

    print("\n=== TONG KET SENDER ===")
    print(f"So goi du lieu (N)       : {stats.num_packets}")
    print(f"Tong so goi da gui       : {stats.total_sent}")
    print(f"Truyen lai tong          : {stats.retransmissions} (mat DATA: {stats.loss_retrans}, mat ACK: {stats.ack_loss_retrans}, truyen trung do RTO nho: {stats.spurious_retrans})")
    print(f"So lan truyen trung binh : {stats.avg_transmissions:.3f}")
    print(f"Tong thoi gian truyen    : {stats.elapsed_sec:.3f} s")
    print(f"Thong luong huu ich (S)  : {stats.goodput_kbps:.2f} kbps")
    print(f"Hieu suat kenh (U)       : {stats.utilization * 100:.2f}%")


if __name__ == "__main__":
    main()
