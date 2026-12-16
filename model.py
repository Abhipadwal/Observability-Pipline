"""Deterministic fluid model. One tick = one second, units = decimal MB."""
from collections import deque

FULL = 500_000 * 100 / 1e6 + 50_000 * 600 / 1e6
RATES = (FULL, 40, 16, 8)
CAP = 400_000  # logical MB, before replication
P0 = 1000 * 1000 / 1e6


def simulate(outage=1800, service=120, duration=4000, burst=0):
    fifo = deque()
    backlog = written = offered = shed = peak = healthy = level = 0
    drained = None
    transitions = []
    for t in range(duration):
        capacity = 0 if t < outage else service
        lag = t - fifo[0][0] if fifo else 0
        if t % 5 == 0:
            previous = level
            if backlog >= .85*CAP or lag >= 300 or (not capacity and lag >= 15):
                level = 3
            elif backlog >= .75*CAP or lag >= 120:
                level = max(level, 2)
            elif backlog >= .60*CAP or lag >= 30:
                level = max(level, 1)
            if level != previous:
                transitions.append((t, level))
                healthy = 0
        incoming = FULL * (2 if t < burst else 1)
        admitted = min(incoming, RATES[level] if level else incoming,
                       max(0, .90*CAP - backlog))
        offered += incoming
        shed += incoming - admitted
        if admitted:
            fifo.append([t, admitted])
            backlog += admitted
        while fifo and capacity:
            sent = min(fifo[0][1], capacity)
            fifo[0][1] -= sent
            backlog -= sent
            written += sent
            capacity -= sent
            if not fifo[0][1]:
                fifo.popleft()
        peak = max(peak, backlog)
        if t >= outage and not backlog and drained is None:
            drained = t + 1 - outage
        healthy = healthy + 1 if service and t >= outage and lag < 15 and backlog < .55*CAP else 0
        if healthy >= 120 and level:
            level -= 1
            transitions.append((t+1, level))
            healthy = 0
        assert written + shed + backlog == offered and 0 <= backlog <= .90*CAP
    return peak, drained, shed, transitions


if __name__ == '__main__':
    for name, params in [('storage outage', {}), ('2x burst', dict(burst=60)),
                         ('weak recovery', dict(service=8)),
                         ('long outage', dict(outage=48000, duration=48000))]:
        result = simulate(**params)
        print(name, 'peak MB, drain seconds, reduced MB, state changes:', result)
    assert simulate()[:3] == (15480, 139, 159576)
    assert simulate(burst=60)[0] == 16680
    assert simulate(service=8)[1] is None
    assert simulate(outage=48000, duration=48000)[0] == .90*CAP
    assert P0 * 86400 == 86400
