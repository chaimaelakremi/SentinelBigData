"""Référentiels métier, sous forme de SQL PostgreSQL. Usage : python -m generator.reference > data/reference.sql

`threat_intel` est tiré au hasard sans regarder les attaques simulées : un flux de renseignement réel
connaît une partie des attaquants et se trompe sur d'autres.
"""
from __future__ import annotations

import numpy as np

from .model import ASSETS, CLIENT_IPS, N_USERS, SERVICES, USER_COUNTRY, account


def _int(ip: str) -> int:
    a, b, c, d = map(int, ip.split("."))
    return (a << 24) + (b << 16) + (c << 8) + d


def rows() -> dict[str, tuple[str, list[tuple]]]:
    rng = np.random.default_rng(42)
    threat = []
    for net, size, cat, score in [("192.0.2.0", 128, "hebergeur abusif", 70), ("198.51.100.64", 64, "reseau de robots", 85),
                                  ("203.0.113.0", 64, "proxy anonyme", 55), ("198.51.100.192", 32, "scan connu", 60)]:
        threat.append((net, _int(net), _int(net) + size - 1, cat, score))
    for ip in rng.choice(CLIENT_IPS, size=60, replace=False):
        threat.append((str(ip), _int(ip), _int(ip), "signalement ancien", int(rng.integers(20, 50))))
    roles = ["admin" if i < 5 else "agent" if i < 60 else "marchand" if i < 600 else "client" for i in range(N_USERS)]
    return {
        "services": ("service VARCHAR(40) PRIMARY KEY, criticality INT NOT NULL, owner VARCHAR(60) NOT NULL, port INT NOT NULL",
                     [(s, c, o, p) for s, c, o, _, p in SERVICES]),
        "assets": ("asset_id VARCHAR(40) PRIMARY KEY, ip VARCHAR(15) NOT NULL UNIQUE, service VARCHAR(40) NOT NULL "
                   "REFERENCES services(service), criticality INT NOT NULL, owner VARCHAR(60) NOT NULL",
                   [(a.asset_id, a.ip, a.service, a.criticality, a.owner) for a in ASSETS]),
        "users": ("account VARCHAR(20) PRIMARY KEY, role VARCHAR(20) NOT NULL, usual_country CHAR(2) NOT NULL",
                  [(account(i), roles[i], str(USER_COUNTRY[i])) for i in range(N_USERS)]),
        "threat_intel": ("id INT PRIMARY KEY, network VARCHAR(15) NOT NULL, ip_from BIGINT NOT NULL, ip_to BIGINT NOT NULL, "
                         "category VARCHAR(40) NOT NULL, score INT NOT NULL", [(i + 1, *t) for i, t in enumerate(threat)]),
    }


def main() -> None:
    lit = lambda v: str(v) if isinstance(v, int) else "'" + str(v) + "'"  # noqa: E731
    data = rows()
    print("BEGIN;")
    for t in reversed(list(data)):
        print(f"DROP TABLE IF EXISTS {t} CASCADE;")
    for t, (ddl, values) in data.items():
        print(f"CREATE TABLE {t} ({ddl});")
        print(f"INSERT INTO {t} VALUES\n" + ",\n".join("(" + ",".join(map(lit, v)) + ")" for v in values) + ";")
    print("COMMIT;")


if __name__ == "__main__":
    main()
