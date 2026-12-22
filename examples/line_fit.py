"""Fit y = 2x + 1 by gradient descent, in plain Python, with logs and progress."""

import time


def fit(payload, context):
    steps = int(payload.get("steps", 1000))
    delay = float(payload.get("delay", 0))  # slow it down to watch or cancel it
    if steps < 1:
        raise ValueError("steps must be at least 1")
    data = [(x / 10, 2 * x / 10 + 1) for x in range(-10, 11)]
    slope = intercept = 0.0
    for step in range(1, steps + 1):
        context()  # stops here if the job was cancelled
        errors = [(slope * x + intercept - y, x) for x, y in data]
        slope -= 0.2 * sum(e * x for e, x in errors) / len(data)
        intercept -= 0.2 * sum(e for e, _ in errors) / len(data)
        if step % max(1, steps // 10) == 0:
            loss = sum(e * e for e, _ in errors) / len(data)
            context.progress(step / steps)
            context.log(f"step {step}/{steps} loss {loss:.6f}")
        time.sleep(delay)
    return {"slope": round(slope, 4), "intercept": round(intercept, 4)}


HANDLERS = {"fit": fit}
