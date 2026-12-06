"""Chapter 3.2.2 complementary Pages: classify only the later Page of a cut."""
from decimal import Decimal
from section83_layout import analyze

SCHEMA = 'section83-complementary-chapter3-v2'
CAP = 10240


def complementary_count(n, ratio):
    if n < 2 or not Decimal(0) <= Decimal(str(ratio)) <= Decimal(1):
        raise ValueError('Need at least two Pages and a ratio in [0, 1]')
    target = Decimal(str(ratio)) * n
    return min(range(n), key=lambda m: (abs(Decimal(m) - target), m))


def boundaries(total, length, ratio):
    if total % length:
        raise ValueError('The canonical source must end on a complete subsequence')
    units = (CAP - 1) // length
    if units < 1:
        raise ValueError('Subsequence length exceeds the supported Page cap')
    n = (total // length + units - 1) // units
    m = complementary_count(n, ratio)
    # Every selected boundary is shifted by one point. Its later Page alone is
    # complementary under P_i.end+1=P_(i+1).start and start % length != 0.
    shifts = {((2 * j + 1) * (n - 1)) // (2 * m) + 1 for j in range(m)}
    assert len(shifts) == m and all(1 <= i < n for i in shifts)
    edges = [(i * (total // length) // n) * length + int(i in shifts) for i in range(n + 1)]
    assert edges[0] == 0 and edges[-1] == total
    assert all(0 < b - a <= CAP for a, b in zip(edges, edges[1:]))
    assert sum(edge % length != 0 for edge in edges[1:-1]) == m
    return edges, m


def check_geometry(pages, length, total, ratio):
    stats = analyze(pages, length, 8)
    ordered = sorted(pages, key=lambda p: int(p['start_time']))
    n = len(ordered); target = complementary_count(n, ratio)
    complementary = []
    for i in range(1, n):
        previous, current = ordered[i - 1], ordered[i]
        if int(previous['end_time']) + 1 != int(current['start_time']):
            raise ValueError('Complementary inputs must be dense, adjacent and unique')
        if int(current['start_time']) % length != 0:
            complementary.append(i)
    if len(complementary) != target or stats['overlap_page_count']:
        raise ValueError('Chapter 3 complementary Page count differs from target')
    if stats['union_end_exclusive'] != total or stats['union_points'] != total or stats['duplicate_rows']:
        raise ValueError('Canonical points changed')
    expected, _ = boundaries(total, length, ratio)
    actual = [(int(p['start_time']), int(p['end_time']) + 1) for p in ordered]
    if actual != list(zip(expected, expected[1:])):
        raise ValueError('Boundary placement differs from the deterministic construction')
    if 'is_complementary_page' in ordered[0]:
        for i, p in enumerate(ordered):
            if int(p['is_complementary_page']) != int(i in complementary):
                raise ValueError('Page classification flag is incorrect')
    participation = stats['complementary_page_count']
    stats.update(complementary_participating_page_count=participation,
                 complementary_page_count=target, chapter3_complementary_page_count=target,
                 designed_complementary_ratio=target / n,
                 page_rows_min=min(int(p['physical_rows']) for p in ordered),
                 page_rows_max=max(int(p['physical_rows']) for p in ordered))
    return stats
