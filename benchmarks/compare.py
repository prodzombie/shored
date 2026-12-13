"""Collect paired Go benchmark samples and summarize their time ratios."""

import subprocess
import tempfile
from statistics import median


def order(variants, block):
    """Rotate a balanced order so each pair runs both ways equally often."""
    positions = {2: (0, 1), 4: (0, 1, 3, 2)}[len(variants)]
    return [variants[(i + block) % len(variants)] for i in positions]


def workloads():
    # Prefix, alternatives (control first), iterations per sample
    yield "Load", ("Distinct", "Limited"), 64
    policies = ("Sync", "Single", "Batch", "Drop")
    for traffic in ("Hot", "Disjoint"):
        for scope in ("Table", "Lifecycle"):
            yield f"ReadLocks/{scope}/{traffic}/", ("1", "16"), 1_500_000
        yield f"PolicyReads/{traffic}/", policies, 1_000_000
    for trace in ("Reuse", "Shifting"):
        yield f"PolicyReplay/{trace}/", policies, 1_000


def plan():
    groups = [(cpu, *work) for cpu in (1, 2) for work in workloads()]
    for block in range(12):
        # Rotate the starting group too. Keep each comparison together.
        for cpu, prefix, variants, n in groups[block:] + groups[:block]:
            for variant in order(variants, block):
                yield block, cpu, prefix + variant, n


def sample(output, name, cpu, n):
    lines = [line for line in output.splitlines() if line.startswith("Benchmark")]
    expected = "Benchmark" + name + ("" if cpu == 1 else f"-{cpu}")
    if len(lines) != 1 or lines[0].split()[:2] != [expected, str(n)]:
        raise ValueError(f"expected only {expected} for {n} iterations, got {lines}")
    fields = lines[0].split()[2:]
    return dict(zip(fields[1::2], map(float, fields[::2]), strict=True))


def collect(binary):
    for block, cpu, name, n in plan():
        pattern = "/".join(f"^{part}$" for part in ("Benchmark" + name).split("/"))
        cmd = [binary, "-test.run=^$", "-test.bench=" + pattern, "-test.benchmem",
               f"-test.benchtime={n}x", f"-test.cpu={cpu}"]
        output = subprocess.check_output(cmd, text=True)
        sample(output, name, cpu, n)
        line = next(s for s in output.splitlines() if s.startswith("Benchmark"))
        print(block + 1, line, sep="\t", flush=True)


def summary(control, candidate):
    """Median paired ratio and central order statistics for 12 blocks."""
    if len(control) != 12 or len(candidate) != 12:
        raise ValueError("expected 12 pairs")
    ratios = sorted(b / a for a, b in zip(control, candidate))
    return median(ratios), ratios[2], ratios[9]

if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        binary = directory + "/shored.test"
        subprocess.run(["go", "test", "-c", "-o", binary, "."], check=True)
        collect(binary)
