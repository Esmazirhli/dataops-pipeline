"""main branch'ine merge -> spark_client'a dağıt -> temizle -> PostgreSQL.

main_watcher        : her dakika main'in commit'ine bakar, değiştiyse pipeline'ı tetikler.
clean_transactions  : kodu SSH ile spark_client'a alır ve çalıştırır.
İki DAG aynı dosyada, böylece ikisi de her zaman aynı commit'ten yüklenir.
"""
import shlex
from datetime import datetime, timedelta

from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Variable, task

LAST_SHA = "last_triggered_main_sha"

with DAG(
    dag_id="main_watcher",
    description="main branch'inde yeni commit varsa pipeline'ı tetikler",
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "cd"],
):

    @task.short_circuit
    def new_commit_on_main(ti=None):
        sha = ti.bundle_instance.version  # GitDagBundle'ın main'den çektiği commit
        print(f"main commit: {sha}")
        return sha if sha != Variable.get(LAST_SHA, default=None) else None

    trigger = TriggerDagRunOperator(
        task_id="trigger_pipeline",
        trigger_dag_id="clean_transactions",
        conf={"sha": "{{ ti.xcom_pull(task_ids='new_commit_on_main') }}"},
    )

    @task
    def remember_commit(sha):
        Variable.set(LAST_SHA, sha)

    sha = new_commit_on_main()
    sha >> trigger >> remember_commit(sha)


# Elle tetiklenirse conf boştur; o zaman DAG'ın kendi commit'i kullanılır.
SHA = "{{ ((dag_run.conf or {}).get('sha') or ti.bundle_instance.version) | sh }}"

DEPLOY = f"""
set -eu
REPO_URL={{{{ var.value.repo_url | sh }}}}
APP="$HOME/dataops-pipeline"
[ -d "$APP/.git" ] || git clone --quiet "$REPO_URL" "$APP"
cd "$APP"
git remote set-url origin "$REPO_URL"
git fetch --quiet origin main
git checkout --quiet --force --detach {SHA}
echo "spark_client'taki commit: $(git rev-parse HEAD)"
"""

RUN = """
set -eu
export S3_ENDPOINT={{ conn.rustfs.extra_dejson.endpoint_url | sh }}
export S3_ACCESS_KEY={{ conn.rustfs.login | sh }}
export S3_SECRET_KEY={{ conn.rustfs.password | sh }}
export PG_HOST={{ conn.traindb.host | sh }} PG_PORT={{ conn.traindb.port }}
export PG_DB={{ conn.traindb.schema | sh }}
export PG_USER={{ conn.traindb.login | sh }} PG_PASSWORD={{ conn.traindb.password | sh }}
python3 "$HOME/dataops-pipeline/jobs/clean_transactions.py"
"""

with DAG(
    dag_id="clean_transactions",
    description="RustFS bronze -> Pandas temizlik -> PostgreSQL traindb",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    user_defined_filters={"sh": lambda value: shlex.quote(str(value))},
    tags=["dataops"],
):
    deploy = SSHOperator(
        task_id="deploy_code_to_spark_client",
        ssh_conn_id="spark_client",
        command=DEPLOY,
        cmd_timeout=120,
    )
    run = SSHOperator(
        task_id="run_cleaning_job",
        ssh_conn_id="spark_client",
        command=RUN,
        cmd_timeout=600,
    )
    deploy >> run
