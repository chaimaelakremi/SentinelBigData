import datetime as dt
import json
import sys

sys.path.insert(0, "/app")
from serving.api.store import Store  # noqa: E402

s, t0 = Store(), float(sys.argv[1])
print(json.dumps({j: [{"ts": r["ts"].timestamp(), "lag": r["lag"], "ms": r["batch_ms"], "rows": r["input_rows"], "p95": r["latency_p95"]}
                      for r in reversed(s.health(j, 200)) if r["ts"].timestamp() >= t0] for j in ("detection", "agregats")}))
