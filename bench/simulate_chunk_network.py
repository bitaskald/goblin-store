#!/usr/bin/env python3
"""Replay recorded storage chunks through an idealized serial network link.

Each chunk-latency entry is ``SIZE:READY_NS`` where READY_NS is measured from
the beginning of that request. A chunk starts transmitting when both the chunk
is ready and the preceding chunk has finished transmitting:

    start_ns = max(ready_ns, previous_end_ns)
    end_ns = start_ns + ceil(size_bytes * 8 / line_rate_bits_per_ns)

The final chunk's end is the simulated last-byte delivery time for the request.
Requests are replayed one at a time, matching the benchmark's serial schedule.
"""

from __future__ import annotations

import argparse
import csv
import sys
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path


NANOSECONDS_PER_SECOND = 1_000_000_000
BYTES_PER_MIB = 1024 * 1024


@dataclass
class Totals:
    requests: int = 0
    returned_bytes: int = 0
    local_completion_ns: int = 0
    wire_transmission_ns: int = 0
    simulated_delivery_ns: int = 0


def positive_bps(gbps: str) -> int:
    try:
        bits_per_second = Decimal(gbps) * Decimal(1_000_000_000)
    except InvalidOperation as error:
        raise argparse.ArgumentTypeError(f"invalid line rate: {gbps}") from error
    if bits_per_second <= 0 or bits_per_second != bits_per_second.to_integral_value():
        raise argparse.ArgumentTypeError(
            "line rate must resolve to a positive whole number of bits per second"
        )
    return int(bits_per_second)


def transmission_ns(size_bytes: int, bits_per_second: int) -> int:
    numerator = size_bytes * 8 * NANOSECONDS_PER_SECOND
    return (numerator + bits_per_second - 1) // bits_per_second


def simulate_chunks(encoded: str, returned_bytes: int, local_completion_ns: int,
                    bits_per_second: int, row_number: int) -> tuple[int, int]:
    if not encoded:
        if returned_bytes != 0:
            raise ValueError(
                f"row {row_number}: {returned_bytes} returned bytes have no chunks"
            )
        return local_completion_ns, 0

    wire_end_ns = 0
    wire_transmission_ns = 0
    chunk_bytes = 0
    previous_ready_ns = 0
    for chunk_number, item in enumerate(encoded.split(";"), start=1):
        try:
            size_text, ready_text = item.split(":", 1)
            size_bytes = int(size_text)
            ready_ns = int(ready_text)
        except (ValueError, TypeError) as error:
            raise ValueError(
                f"row {row_number}, chunk {chunk_number}: malformed chunk {item!r}"
            ) from error
        if size_bytes < 0 or ready_ns < 0:
            raise ValueError(
                f"row {row_number}, chunk {chunk_number}: negative size or timestamp"
            )
        if chunk_number > 1 and ready_ns < previous_ready_ns:
            raise ValueError(
                f"row {row_number}, chunk {chunk_number}: callbacks are out of order"
            )

        start_ns = max(ready_ns, wire_end_ns)
        duration_ns = transmission_ns(size_bytes, bits_per_second)
        wire_end_ns = start_ns + duration_ns
        wire_transmission_ns += duration_ns
        chunk_bytes += size_bytes
        previous_ready_ns = ready_ns

    if chunk_bytes != returned_bytes:
        raise ValueError(
            f"row {row_number}: chunks total {chunk_bytes}, returned {returned_bytes}"
        )
    return wire_end_ns, wire_transmission_ns


def summarize(path: Path, engines: set[str], bits_per_second: int) -> list[dict[str, object]]:
    groups: dict[tuple[str, str], Totals] = {}
    with path.open(newline="") as source:
        reader = csv.DictReader(source)
        required = {
            "engine",
            "io_mode",
            "returned_bytes",
            "time_to_end_ns",
            "chunk_latencies",
            "status",
        }
        if reader.fieldnames is None or not required.issubset(reader.fieldnames):
            missing = sorted(required.difference(reader.fieldnames or ()))
            raise ValueError(f"{path}: missing CSV columns: {', '.join(missing)}")

        for row_number, row in enumerate(reader, start=2):
            if row["status"] != "ok" or (engines and row["engine"] not in engines):
                continue
            returned_bytes = int(row["returned_bytes"])
            local_completion_ns = int(row["time_to_end_ns"])
            if returned_bytes < 0 or local_completion_ns < 0:
                raise ValueError(f"row {row_number}: negative byte count or completion time")

            simulated_delivery_ns, wire_transmission_ns = simulate_chunks(
                row["chunk_latencies"],
                returned_bytes,
                local_completion_ns,
                bits_per_second,
                row_number,
            )
            totals = groups.setdefault((row["engine"], row["io_mode"]), Totals())
            totals.requests += 1
            totals.returned_bytes += returned_bytes
            totals.local_completion_ns += local_completion_ns
            totals.wire_transmission_ns += wire_transmission_ns
            totals.simulated_delivery_ns += simulated_delivery_ns

    rows: list[dict[str, object]] = []
    for (engine, io_mode), totals in sorted(groups.items()):
        local_seconds = totals.local_completion_ns / NANOSECONDS_PER_SECOND
        simulated_seconds = totals.simulated_delivery_ns / NANOSECONDS_PER_SECOND
        mebibytes = totals.returned_bytes / BYTES_PER_MIB
        rows.append(
            {
                "source": str(path),
                "engine": engine,
                "io_mode": io_mode,
                "requests": totals.requests,
                "returned_bytes": totals.returned_bytes,
                "line_rate_bps": bits_per_second,
                "local_completion_ns": totals.local_completion_ns,
                "local_mib_per_s": mebibytes / local_seconds,
                "wire_transmission_ns": totals.wire_transmission_ns,
                "storage_wire_overlap_ns": (
                    totals.local_completion_ns
                    + totals.wire_transmission_ns
                    - totals.simulated_delivery_ns
                ),
                "simulated_delivery_ns": totals.simulated_delivery_ns,
                "simulated_mib_per_s": mebibytes / simulated_seconds,
            }
        )
    if not rows:
        selected = ", ".join(sorted(engines)) if engines else "any engine"
        raise ValueError(f"{path}: no successful rows matched {selected}")
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reads", type=Path, help="benchmark reads.csv")
    parser.add_argument(
        "--engine",
        action="append",
        default=[],
        help="include this engine; repeat as needed (default: all)",
    )
    parser.add_argument(
        "--line-rate-gbps",
        default="0.937",
        metavar="GBPS",
        help="idealized decimal gigabits per second [0.937]",
    )
    parser.add_argument("--output", type=Path, help="write CSV here instead of stdout")
    args = parser.parse_args()

    bits_per_second = positive_bps(args.line_rate_gbps)
    rows = summarize(args.reads, set(args.engine), bits_per_second)
    fields = [
        "source",
        "engine",
        "io_mode",
        "requests",
        "returned_bytes",
        "line_rate_bps",
        "local_completion_ns",
        "local_mib_per_s",
        "wire_transmission_ns",
        "storage_wire_overlap_ns",
        "simulated_delivery_ns",
        "simulated_mib_per_s",
    ]
    destination = args.output.open("w", newline="") if args.output else None
    output = destination if destination is not None else sys.stdout
    try:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    finally:
        if destination is not None:
            destination.close()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        raise SystemExit(1) from error
