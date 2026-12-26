"""
Person 1 - Q1: minimum, maximum and average page size.

Run from the project root:
    python -m src.person1
"""

import time

from src.shared import DATASET, PROJECT_ROOT, get_spark_context, load_records


# ---------------- Method 1: MapReduce ----------------
def reduce_stats(a, b):
    """Combine two (min, max, sum, count) tuples."""
    return (min(a[0], b[0]), max(a[1], b[1]), a[2] + b[2], a[3] + b[3])


def q1_mapreduce(sizes):
    try:
        mn, mx, total, count = sizes.map(lambda s: (s, s, s, 1)).reduce(reduce_stats)
    except ValueError:  # reduce() on an empty RDD
        return None
    return mn, mx, total / count


# ---------------- Method 2: Loop ----------------
def q1_loop(sizes):
    # collect() brings all sizes to the driver so we can loop over them.
    # Limitation: all data must fit in driver memory, and it runs on one core.
    minimum = maximum = None
    total = count = 0
    for s in sizes.collect():
        if minimum is None or s < minimum:
            minimum = s
        if maximum is None or s > maximum:
            maximum = s
        total += s
        count += 1
    if count == 0:
        return None
    return minimum, maximum, total / count


def main():
    sc = get_spark_context("Person1-Q1")          # Spark start-up is not timed

    lines = sc.textFile(DATASET.as_posix())
    records = load_records(sc)
    sizes = records.map(lambda r: r[3])           # field 3 = page size (not hits)
    total_lines = lines.count()
    valid = sizes.count()

    # Each timed method reads + parses the file itself (same input for both).

    start = time.perf_counter()
    result_mr = q1_mapreduce(sizes)
    time_mr = time.perf_counter() - start

    start = time.perf_counter()
    result_loop = q1_loop(sizes)
    time_loop = time.perf_counter() - start

    def show(name, result, seconds):
        if result is None:
            return f"{name}: no valid records\n"
        mn, mx, avg = result
        return (f"{name}\n  Min: {mn:,} bytes\n  Max: {mx:,} bytes\n"
                f"  Average: {avg:,.2f} bytes\n  Time: {seconds:.2f} s\n")

    output = (
        f"Q1 - Page size statistics\n"
        f"Lines: {total_lines:,} | valid: {valid:,} | malformed: {total_lines - valid:,}\n\n"
        + show("MapReduce", result_mr, time_mr) + "\n"
        + show("Loop", result_loop, time_loop) + "\n"
        + f"Same result: {'YES' if result_mr == result_loop else 'NO'}\n"
    )
    print(output)
    (PROJECT_ROOT / "results").mkdir(exist_ok=True)
    (PROJECT_ROOT / "results" / "person1_results.txt").write_text(output, encoding="utf-8")


if __name__ == "__main__":
    main()
