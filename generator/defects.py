"""Défauts injectés volontairement, à taux connus : ils servent à prouver que les contrôles qualité fonctionnent."""
from __future__ import annotations

import numpy as np

# Un événement porte au plus un défaut, ce qui rend les totaux vérifiables à l'unité près.
RATES = {"malformee": .002, "horodatage_invalide": .003, "champ_manquant": .005, "casse": .010,
         "doublon": .010, "retard": .020}
NAMES = list(RATES)
_CUM = np.cumsum(list(RATES.values()))


def draw(rng: np.random.Generator, n: int) -> np.ndarray:
    """Indice du défaut de chaque événement, len(NAMES) = aucun."""
    return np.searchsorted(_CUM, rng.random(n), side="right")


def alter(rng: np.random.Generator, e: dict, defect: str) -> None:
    if defect == "horodatage_invalide":
        web = e["source_type"] == "web_access"
        e["time_text"] = ["--/---/---- --:--:--", "32/Foo/2026:25:61:61 +0000"][int(rng.integers(2))] if web \
            else ["hier", "0000-00-00 00:00", "2026-13-45"][int(rng.integers(3))]
    elif defect == "champ_manquant":
        e["src_ip"] = None
    elif defect == "casse":
        key = {"web_access": "method", "auth_events": "result", "network_flows": "protocol"}[e["source_type"]]
        e[key] = e[key].swapcase()


def truncate(rng: np.random.Generator, line: str) -> str:
    """Ligne coupée en cours d'écriture : le début reste lisible, la fin manque."""
    return line[:int(len(line) * rng.uniform(.35, .75))]
