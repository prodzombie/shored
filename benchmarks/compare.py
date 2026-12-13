"""Collect paired Go benchmark samples and summarize their time ratios."""


def order(variants, block):
    """Rotate a balanced order so each pair runs both ways equally often."""
    positions = {2: (0, 1), 4: (0, 1, 3, 2)}[len(variants)]
    return [variants[(i + block) % len(variants)] for i in positions]
