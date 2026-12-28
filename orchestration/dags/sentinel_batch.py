"""DAG batch de Sentinel Lake. Chaque tâche appelle le script utilisé par `make batch` : une seule logique, deux déclencheurs."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

ENV = {"BATCH_ID": "af-{{ ts_nodash }}"}

with DAG(
    dag_id="sentinel_batch", description="Sources -> Bronze -> Silver -> Gold -> Cassandra -> covered_until",
    start_date=datetime(2026, 12, 1), schedule="0 2 * * *", catchup=False,
    max_active_runs=1,       # deux batches simultanés se disputeraient la même frontière
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30), "execution_timeout": timedelta(minutes=20)},
    tags=["sentinel"],
) as dag:
    def step(name: str, **kw) -> BashOperator:
        return BashOperator(task_id=name.replace("-", "_"), bash_command=f"bash /app/scripts/batch.sh {name} ", env=ENV, append_env=True, **kw)

    # Sans nouvel essai : une règle critique en échec doit arrêter la chaîne, pas être rejouée.
    q = {layer: step(f"quality-{layer}", retries=0) for layer in ("bronze", "silver", "gold")}
    [step("load"), step("sqoop")] >> step("reference") >> step("bronze") >> q["bronze"] >> step("silver") >> q["silver"] \
        >> step("gold") >> q["gold"] >> step("publish") >> step("maintenance", trigger_rule=TriggerRule.ALL_SUCCESS)
