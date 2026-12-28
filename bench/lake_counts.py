"""Comptes de Silver. `fichiers` porte sur l'historique, stable même quand le flux continue d'écrire."""
import json

from common.config import table
from common.session import get_spark

s = get_spark("counts")
f = s.sql(f"""SELECT source_type, count(*), sum(bytes), count(DISTINCT event_id) FROM {table('silver', 'security_events')}
    WHERE origin = 'fichier' GROUP BY 1 ORDER BY 1""").collect()
q = s.sql(f"SELECT count(*) FROM {table('silver', 'quarantine')} WHERE origin = 'fichier'").first()[0]
d = s.sql(f"SELECT count(*) - count(DISTINCT event_id) FROM {table('silver', 'security_events')}").first()[0]
print(json.dumps({"fichiers": dict({r[0]: [r[1], int(r[2] or 0)] for r in f}, quarantaine=q), "doublons_event_id": d}))
