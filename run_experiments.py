"""
run_experiments.py - Chay tu dong 3 kich ban kiem thu giao thuc Stop-and-Wait ARQ
tren nen ket noi TCP that (127.0.0.1) va xuat 2 bieu do PNG doi chieu bao cao.

3 kich ban theo tai lieu Mini Project Topic 1 (T1):
    - Test 1: Kiem chung tinh dung dan qua 4 kich ban (binh thuong, mat DATA,
              mat ACK, loi bit CRC-32) voi 4 goi 'Vu', 'Khanh', 'Duy', '20213850', RTO = 50 ms.
    - Test 2: Khao sat anh huong cua xac suat mat goi P_e in {0, 5, 10, 20, 30}%
              (N = 80 goi, RTT = 20 ms, RTO = 50 ms) va doi chieu ly thuyet E[T].
              Xuat bieu do: fig1_pe_comparison.png
    - Test 3: Khao sat su danh doi cua RTO in {15, 30, 50, 100, 200} ms
              (N = 60 goi, P_e = 10%, RTT = 20 +/- 3 ms, cung seed).
              Xuat bieu do: fig2_rto_tradeoff.png

Kich ban bo sung (chi chay khi goi rieng, khong nam trong --test all):
    - Test 4: Giong Test 2 nhung 5 muc P_e duoc chon NGAU NHIEN tu 0% den 30%,
              moi lan chay mot khac. Xuat bieu do: fig3_random_loss.png

Cach chay:
    python run_experiments.py
    python run_experiments.py --test 1
    python run_experiments.py --test 2
    python run_experiments.py --test 3
    python run_experiments.py --test 4
    python run_experiments.py --test 4 --seed 123   (lap lai dung mot lan chay)
"""

from __future__ import annotations

import argparse
import os
import random
import threading
import time
from dataclasses import dataclass

from protocol import (
    DEFAULT_HOST,
    DEFAULT_PAYLOAD_SIZE,
    DEFAULT_PORT,
    DEFAULT_RTO,
    DEFAULT_TP,
    DEFAULT_TS,
    format_payload_preview,
    high_res_timer,
    make_fixed_payload,
)
from receiver import ReceiverStats, run_receiver
from sender import SenderStats, run_sender


@dataclass
class PeSweepRow:
    pe: float
    retransmissions: int
    n_bar_meas: float
    n_bar_theory: float
    goodput_meas: float
    goodput_theory: float
    u_meas_pct: float
    u_theory_pct: float


@dataclass
class RtoSweepRow:
    rto_ms: int
    total_sent: int
    retrans_total: int
    loss_retrans: int
    spurious_retrans: int
    elapsed_sec: float
    goodput_kbps: float


def _run_tcp_session(
    messages: list[bytes],
    *,
    port: int,
    ts: float = DEFAULT_TS,
    tp: float = DEFAULT_TP,
    jitter: float = 0.0,
    p_loss_data: float = 0.0,
    p_loss_ack: float = 0.0,
    rto: float = DEFAULT_RTO,
    seed: int | None = 20213850,
    drop_data_once: set[str] | None = None,
    corrupt_data_once: set[str] | None = None,
    drop_ack_once: set[str] | None = None,
    verbose: bool = False,
) -> tuple[SenderStats, ReceiverStats, list[str]]:
    """Khoi chay Receiver (luong server) va Sender (client) tren TCP socket that."""
    ready_event = threading.Event()
    rx_container: dict[str, ReceiverStats] = {}
    rx_error: list[BaseException] = []
    logs: list[str] = []
    log_lock = threading.Lock()
    t0 = time.perf_counter()

    def thread_safe_log(line: str) -> None:
        with log_lock:
            logs.append(line)
            if verbose:
                print(line)

    # Chia deu bien thien RTT (+/- jitter_rtt) cho moi chieu truyen
    one_way_jitter = jitter / 2.0

    def receiver_target() -> None:
        try:
            rx_container["stats"] = run_receiver(
                host=DEFAULT_HOST,
                port=port,
                tp=tp,
                jitter=one_way_jitter,
                p_loss_ack=p_loss_ack,
                seed=(seed + 1000) if seed is not None else None,
                drop_ack_once_for_labels=drop_ack_once,
                verbose=verbose,
                start_time=t0,
                log_fn=thread_safe_log,
                ready_event=ready_event,
                idle_timeout=20.0,
            )
        except BaseException as exc:  # pragma: no cover
            rx_error.append(exc)
            ready_event.set()

    rx_thread = threading.Thread(target=receiver_target, daemon=True)
    rx_thread.start()
    ready_event.wait(timeout=5.0)
    if rx_error:
        raise rx_error[0]

    sender_stats = run_sender(
        messages=messages,
        host=DEFAULT_HOST,
        port=port,
        ts=ts,
        tp=tp,
        jitter=one_way_jitter,
        p_loss_data=p_loss_data,
        rto=rto,
        seed=seed,
        drop_data_once_for_labels=drop_data_once,
        corrupt_data_once_for_labels=corrupt_data_once,
        verbose=verbose,
        start_time=t0,
        log_fn=thread_safe_log,
    )

    rx_thread.join(timeout=5.0)
    if rx_error:
        raise rx_error[0]
    if "stats" not in rx_container:
        raise RuntimeError("Receiver khong tra ve thong ke sau khi ket thuc phien.")

    rx_stats = rx_container["stats"]
    if rx_stats.delivered_messages != messages:
        raise AssertionError(
            f"Sai lech du lieu ban giao! Gui {len(messages)} goi, "
            f"nhan dung {len(rx_stats.delivered_messages)} goi."
        )

    return sender_stats, rx_stats, logs


def run_test1_correctness(output_dir: str) -> None:
    """Test 1: Kiem chung 4 kich ban (khong loi, mat DATA, mat ACK, loi bit)."""
    print("=" * 78)
    print("TEST 1: KIEM CHUNG TINH DUNG DAN QUA 4 KICH BAN THUC TE (RTO = 50 ms)")
    print("=" * 78)
    print("Kich ban tiem su co o lan gui dau:")
    print("  - 'Vu'       (seq=0): Truyen binh thuong")
    print("  - 'Khanh'    (seq=1): Mat goi DATA tren duong truyen")
    print("  - 'Duy'      (seq=0): Mat goi ACK_0 -> Kiem chung loai bo goi trung")
    print("  - '20213850' (seq=1): Loi dao bit DATA -> Kiem chung loc CRC-32\n")

    messages = [
        make_fixed_payload(part, size=DEFAULT_PAYLOAD_SIZE)
        for part in ("Vu", "Khanh", "Duy", "20213850")
    ]

    tx_stats, rx_stats, logs = _run_tcp_session(
        messages,
        port=DEFAULT_PORT,
        ts=DEFAULT_TS,
        tp=DEFAULT_TP,
        rto=0.050,
        drop_data_once={"Khanh"},
        drop_ack_once={"Duy"},
        corrupt_data_once={"20213850"},
        verbose=True,
    )

    delivered_labels = [format_payload_preview(m) for m in rx_stats.delivered_messages]
    print("\n--- Ket qua kiem chung Test 1 ---")
    print(f"Danh sach goi ban giao : {delivered_labels} ({len(delivered_labels)}/4 goi)")
    print(f"Thong tin ghep lai     : {''.join(delivered_labels)}")
    print(f"Tong so goi da phat    : {tx_stats.total_sent} (truyen lai: {tx_stats.retransmissions})")
    print(f"Goi trung da loai bo   : {rx_stats.duplicate_packets}")
    print(f"Goi loi CRC-32 da huy  : {rx_stats.corrupted_packets}")
    print("Trang thai kiem chung  : DAT (100% du lieu chinh xac, dung thu tu)\n")

    os.makedirs(output_dir, exist_ok=True)
    log_path = os.path.join(output_dir, "test1_log.txt")
    with open(log_path, "w", encoding="utf-8") as f:
        f.write("\n".join(logs) + "\n")
    print(f"[Da luu nhat ky Test 1 tai: {log_path}]\n")


def run_test2_pe_sweep(
    seed: int = 20213850,
    output_dir: str = ".",
    make_plot: bool = True,
) -> list[PeSweepRow]:
    """Test 2: Quet xac suat mat goi P_e in {0%, 5%, 10%, 20%, 30%}."""
    print("=" * 78)
    print("TEST 2: ANH HUONG CUA XAC SUAT MAT GOI P_e DEN THONG LUONG (N = 80 goi)")
    print("=" * 78)

    rows = _run_pe_sweep([0.00, 0.05, 0.10, 0.20, 0.30], seed, DEFAULT_PORT + 10)
    if make_plot:
        _plot_pe_sweep(rows, output_dir, "Test 2", "fig1_pe_comparison.png")
    return rows


def run_test4_random_loss(
    seed: int | None = None,
    output_dir: str = ".",
    make_plot: bool = True,
) -> list[PeSweepRow]:
    """Test 4: Giong Test 2 nhung 5 muc P_e chon ngau nhien tu 0% den 30%."""
    if seed is None:
        seed = random.SystemRandom().randrange(1_000_000)
    pe_percents = sorted(random.Random(seed).sample(range(31), 5))

    print("=" * 78)
    print("TEST 4: XAC SUAT MAT GOI P_e NGAU NHIEN TU 0% DEN 30% (N = 80 goi)")
    print("=" * 78)
    print(f"Cac muc P_e duoc chon : {', '.join(f'{x}%' for x in pe_percents)}")
    print(f"Muon chay lai y het   : python run_experiments.py --test 4 --seed {seed}\n")

    rows = _run_pe_sweep([x / 100.0 for x in pe_percents], seed, DEFAULT_PORT + 40)
    if make_plot:
        _plot_pe_sweep(rows, output_dir, "Test 4", "fig3_random_loss.png")
    return rows


def _run_pe_sweep(
    pe_values: list[float],
    seed: int,
    base_port: int,
) -> list[PeSweepRow]:
    """Chay 80 goi cho moi muc P_e, in bang ket qua va doi chieu ly thuyet E[T]."""
    n_packets = 80
    ts = DEFAULT_TS          # 8 ms
    tp = DEFAULT_TP          # 10 ms
    rtt = 2.0 * tp           # 20 ms
    rto = DEFAULT_RTO        # 50 ms
    payload_bits = DEFAULT_PAYLOAD_SIZE * 8  # 8000 bits

    messages = [
        make_fixed_payload(f"PKT_{i:03d}", size=DEFAULT_PAYLOAD_SIZE)
        for i in range(n_packets)
    ]

    rows: list[PeSweepRow] = []
    for idx, pe in enumerate(pe_values):
        tx_stats, rx_stats, _ = _run_tcp_session(
            messages,
            port=base_port + idx,
            ts=ts,
            tp=tp,
            jitter=0.0,
            p_loss_data=pe,
            rto=rto,
            seed=seed + idx,
            verbose=False,
        )
        assert len(rx_stats.delivered_messages) == n_packets

        # Cong thuc ly thuyet Muc 1.4:
        # E[T] = (P_e / (1 - P_e)) * (t_s + t_timeout) + (t_s + RTT)
        n_bar_theory = 1.0 / (1.0 - pe)
        e_t = (pe / (1.0 - pe)) * (ts + rto) + (ts + rtt)
        goodput_theory = payload_bits / e_t / 1000.0
        u_theory_pct = (ts / e_t) * 100.0

        rows.append(
            PeSweepRow(
                pe=pe,
                retransmissions=tx_stats.retransmissions,
                n_bar_meas=tx_stats.avg_transmissions,
                n_bar_theory=n_bar_theory,
                goodput_meas=tx_stats.goodput_kbps,
                goodput_theory=goodput_theory,
                u_meas_pct=tx_stats.utilization * 100.0,
                u_theory_pct=u_theory_pct,
            )
        )

    header = (
        f"{'P_e (%)':>8} | {'Truyen lai':>10} | {'N_bar do':>9} | {'N_bar LT':>9} | "
        f"{'Goodput do':>11} | {'Goodput LT':>11} | {'U do (%)':>9}"
    )
    print(header)
    print("-" * len(header))
    for r in rows:
        print(
            f"{r.pe * 100:7.0f}% | {r.retransmissions:10d} | {r.n_bar_meas:9.3f} | "
            f"{r.n_bar_theory:9.3f} | {r.goodput_meas:8.2f} kb | "
            f"{r.goodput_theory:8.2f} kb | {r.u_meas_pct:8.2f}%"
        )
    print()

    return rows


def run_test3_rto_tradeoff(
    seed: int = 20213850,
    output_dir: str = ".",
    make_plot: bool = True,
) -> list[RtoSweepRow]:
    """Test 3: Khao sat su danh doi cua RTO in {15, 30, 50, 100, 200} ms."""
    print("=" * 78)
    print("TEST 3: SU DANH DOI KHI LUA CHON THOI GIAN CHO TRUYEN LAI RTO (N = 60 goi)")
    print("=" * 78)

    n_packets = 60
    pe = 0.10
    ts = DEFAULT_TS          # 8 ms
    tp = DEFAULT_TP          # 10 ms (RTT = 20 +/- 3 ms)
    rtt_jitter = 0.003       # +/- 3 ms tong RTT
    rto_ms_values = [15, 30, 50, 100, 200]

    messages = [
        make_fixed_payload(f"RTO_{i:03d}", size=DEFAULT_PAYLOAD_SIZE)
        for i in range(n_packets)
    ]

    rows: list[RtoSweepRow] = []
    for idx, rto_ms in enumerate(rto_ms_values):
        tx_stats, rx_stats, _ = _run_tcp_session(
            messages,
            port=DEFAULT_PORT + 30 + idx,
            ts=ts,
            tp=tp,
            jitter=rtt_jitter,
            p_loss_data=pe,
            rto=rto_ms / 1000.0,
            seed=seed,  # Cung seed de so sanh cong bang
            verbose=False,
        )
        assert len(rx_stats.delivered_messages) == n_packets

        rows.append(
            RtoSweepRow(
                rto_ms=rto_ms,
                total_sent=tx_stats.total_sent,
                retrans_total=tx_stats.retransmissions,
                loss_retrans=tx_stats.loss_retrans,
                # Test 3 khong lam mat ACK: DATA da toi ma van het gio deu la truyen trung
                spurious_retrans=tx_stats.spurious_retrans + tx_stats.ack_loss_retrans,
                elapsed_sec=tx_stats.elapsed_sec,
                goodput_kbps=tx_stats.goodput_kbps,
            )
        )

    header = (
        f"{'RTO (ms)':>8} | {'Tong gui':>9} | {'Truyen lai':>10} | "
        f"{'Truyen trung':>12} | {'Thoi gian (s)':>13} | {'Goodput (kbps)':>14}"
    )
    print(header)
    print("-" * len(header))
    for r in rows:
        print(
            f"{r.rto_ms:8d} | {r.total_sent:9d} | {r.retrans_total:10d} | "
            f"{r.spurious_retrans:12d} | {r.elapsed_sec:13.3f} | {r.goodput_kbps:14.2f}"
        )
    print()

    if make_plot:
        _plot_test3(rows, output_dir)

    return rows


def _plot_pe_sweep(
    rows: list[PeSweepRow], output_dir: str, test_name: str, file_name: str
) -> None:
    """Ve bieu do theo P_e (Test 2 va Test 4): So sanh Goodput va N_bar giua thuc nghiem TCP va ly thuyet E[T]."""
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print(f"[Canh bao] Chua cai dat matplotlib -> Bo qua ve bieu do {test_name}.")
        print("           Cai dat bang lenh: pip install matplotlib\n")
        return

    pe_pct = [r.pe * 100.0 for r in rows]
    gp_theory = [r.goodput_theory for r in rows]
    gp_meas = [r.goodput_meas for r in rows]
    n_theory = [r.n_bar_theory for r in rows]
    n_meas = [r.n_bar_meas for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.4), dpi=200)

    # Bieu do trai: Goodput theo P_e
    ax1.plot(
        pe_pct, gp_theory, "--s", color="#1f3a60", linewidth=2.0, markersize=6,
        label="Lý thuyết E[T]",
    )
    ax1.plot(
        pe_pct, gp_meas, "-o", color="#c62828", linewidth=2.0, markersize=6,
        label="Thực nghiệm TCP",
    )
    ax1.set_title("Thông lượng hữu ích theo $P_e$", fontweight="bold", color="#1f3a60")
    ax1.set_xlabel("Xác suất mất gói $P_e$ (%)")
    ax1.set_ylabel("Goodput (kbps)")
    ax1.set_ylim(0, max(gp_theory + gp_meas) * 1.15)
    ax1.grid(True, linestyle="--", alpha=0.35)
    ax1.legend(frameon=True)

    # Bieu do phai: So lan truyen trung binh N_bar
    ax2.plot(
        pe_pct, n_theory, "--s", color="#1f3a60", linewidth=2.0, markersize=6,
        label="Lý thuyết $1/(1 - P_e)$",
    )
    ax2.plot(
        pe_pct, n_meas, "-o", color="#0f766e", linewidth=2.0, markersize=6,
        label="Thực nghiệm TCP",
    )
    ax2.set_title("Số lần truyền trung bình $\\bar{N}$", fontweight="bold", color="#1f3a60")
    ax2.set_xlabel("Xác suất mất gói $P_e$ (%)")
    ax2.set_ylabel("Số lần truyền / gói")
    ax2.set_ylim(0.9, max(n_theory + n_meas) * 1.15)
    ax2.grid(True, linestyle="--", alpha=0.35)
    ax2.legend(frameon=True)

    fig.tight_layout()
    os.makedirs(output_dir, exist_ok=True)
    out_path = os.path.join(output_dir, file_name)
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)
    print(f"[Da xuat bieu do {test_name}: {out_path}]\n")


def _plot_test3(rows: list[RtoSweepRow], output_dir: str) -> None:
    """Ve bieu do 2: Danh doi Goodput va phan loai goi truyen lai theo RTO."""
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("[Canh bao] Chua cai dat matplotlib -> Bo qua ve bieu do Test 3.")
        print("           Cai dat bang lenh: pip install matplotlib\n")
        return

    rtos = [r.rto_ms for r in rows]
    goodputs = [r.goodput_kbps for r in rows]
    loss_retrans = [r.loss_retrans for r in rows]
    spurious_retrans = [r.spurious_retrans for r in rows]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.4), dpi=200)

    # Bieu do trai: Goodput theo RTO
    ax1.plot(
        rtos, goodputs, "-o", color="#1f3a60", linewidth=2.0, markersize=6,
        label="Goodput thực nghiệm",
    )
    ax1.axvline(
        x=20, color="#c62828", linestyle=":", linewidth=1.8,
        label="RTT trung bình (20 ms)",
    )
    ax1.set_title("Thông lượng hữu ích theo RTO", fontweight="bold", color="#1f3a60")
    ax1.set_xlabel("Thời gian chờ truyền lại RTO (ms)")
    ax1.set_ylabel("Goodput (kbps)")
    ax1.set_ylim(0, max(goodputs) * 1.18)
    ax1.grid(True, linestyle="--", alpha=0.35)
    ax1.legend(frameon=True)

    # Bieu do phai: Cot chong phan loai goi truyen lai
    x_pos = list(range(len(rtos)))
    bar_width = 0.56
    ax2.bar(
        x_pos, loss_retrans, width=bar_width, color="#1f3a60",
        label="Truyền lại do mất gói",
    )
    ax2.bar(
        x_pos, spurious_retrans, width=bar_width, bottom=loss_retrans,
        color="#d97706", label="Truyền trùng (RTO nhỏ)",
    )
    ax2.set_xticks(x_pos)
    ax2.set_xticklabels([str(v) for v in rtos])
    ax2.set_title("Phân loại gói truyền lại ($P_e = 10\\%$)", fontweight="bold", color="#1f3a60")
    ax2.set_xlabel("RTO (ms)")
    ax2.set_ylabel("Số gói truyền lại (trên 60 gói)")
    ax2.grid(True, axis="y", linestyle="--", alpha=0.35)
    ax2.legend(frameon=True)

    fig.tight_layout()
    os.makedirs(output_dir, exist_ok=True)
    out_path = os.path.join(output_dir, "fig2_rto_tradeoff.png")
    fig.savefig(out_path, bbox_inches="tight")
    plt.close(fig)
    print(f"[Da xuat bieu do Test 3: {out_path}]\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chay 3 thi nghiem Stop-and-Wait ARQ tren TCP va xuat 2 bieu do PNG"
    )
    parser.add_argument(
        "--test",
        choices=["all", "1", "2", "3", "4"],
        default="all",
        help="Chon kich ban can chay (mac dinh: all = Test 1 + 2 + 3; 4 = mat goi ngau nhien 0-30%%)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Seed ngau nhien (mac dinh: 20213850 cho Test 2 va Test 3; Test 4 moi lan mot khac)",
    )
    parser.add_argument(
        "--output-dir",
        default=".",
        help="Thu muc luu bieu do PNG va file log (mac dinh: thu muc hien tai)",
    )
    parser.add_argument(
        "--no-plot",
        action="store_true",
        help="Chi in bang ket qua, khong xuat file anh PNG",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    make_plot = not args.no_plot
    fixed_seed = 20213850 if args.seed is None else args.seed

    with high_res_timer():
        if args.test in ("all", "1"):
            run_test1_correctness(output_dir=args.output_dir)
        if args.test in ("all", "2"):
            run_test2_pe_sweep(
                seed=fixed_seed,
                output_dir=args.output_dir,
                make_plot=make_plot,
            )
        if args.test in ("all", "3"):
            run_test3_rto_tradeoff(
                seed=fixed_seed,
                output_dir=args.output_dir,
                make_plot=make_plot,
            )
        if args.test == "4":
            run_test4_random_loss(
                seed=args.seed,
                output_dir=args.output_dir,
                make_plot=make_plot,
            )


if __name__ == "__main__":
    main()
