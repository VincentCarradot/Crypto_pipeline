# airflow/dags/daily_crypto_analysis_dag.py
from __future__ import annotations

import os
import io
import math
import json
import logging
from datetime import datetime, timedelta, date

from airflow import DAG
from airflow.models import Variable
from airflow.utils.email import send_email_smtp
from airflow.utils.state import State
from airflow.utils.timezone import make_aware, utc
from airflow.operators.python import PythonOperator, get_current_context
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.trigger_rule import TriggerRule
from airflow.utils.timeout import timeout

# ------------------------------
# Config
# ------------------------------
REPORT_DIR = os.environ.get("REPORT_DIR", "/opt/airflow/reports")
os.makedirs(REPORT_DIR, exist_ok=True)

CONN_ID = os.environ.get("POSTGRES_CONN_ID", "postgres_default")

# Email de notification (optionnel: définir AIRFLOW__SMTP__...)
REPORT_NOTIFY_EMAIL = Variable.get("REPORT_NOTIFY_EMAIL", default_var="")

DEFAULT_MIN_ROWS = int(os.environ.get("DAILY_MIN_ROWS", Variable.get("DAILY_MIN_ROWS", default_var="1")))


def load_data_libraries():
    """Charge les bibliothèques lourdes uniquement pendant l'exécution d'une tâche."""
    global np, pd
    import numpy as _np
    import pandas as _pd

    np, pd = _np, _pd


def load_plot_library():
    """Évite de charger Matplotlib lors du parsing du DagBag Airflow."""
    global plt
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as _plt

    plt = _plt

# ------------------------------
# Fenêtre temporelle = "hier" (UTC)
# ------------------------------
def yesterday_bounds():
    # Fenêtre UTC [00:00; 23:59:59]
    today = datetime.utcnow().date()
    yday = today - timedelta(days=1)
    start = datetime(yday.year, yday.month, yday.day, 0, 0, 0)
    end = start + timedelta(days=1)
    return yday, start, end


def analysis_bounds(context=None):
    """Resout la date cible pour les runs planifies et manuels."""
    if not context:
        target_date = datetime.utcnow().date() - timedelta(days=1)
    else:
        dag_run = context["dag_run"]
        configured = (dag_run.conf or {}).get("target_date")
        if configured:
            try:
                target_date = datetime.strptime(configured, "%Y-%m-%d").date()
            except (TypeError, ValueError) as exc:
                raise AirflowFailException(
                    "target_date doit respecter le format YYYY-MM-DD"
                ) from exc
        elif dag_run.external_trigger:
            target_date = context["logical_date"].date()
        else:
            target_date = context["data_interval_start"].date()

    start = datetime(target_date.year, target_date.month, target_date.day, 0, 0, 0)
    end = start + timedelta(days=1)
    return target_date, start, end

# ------------------------------
# Tâche 1: Vérification données
# ------------------------------
def check_data_availability(**context):
    yday, start, end = analysis_bounds(context)
    hook = PostgresHook(CONN_ID)
    sql = """
        SELECT COUNT(*)
        FROM crypto_prices
        WHERE "timestamp" >= %(start)s AND "timestamp" < %(end)s
    """
    cnt = hook.get_first(sql, parameters={"start": start, "end": end})[0]
    logging.info(f"Nombre d'enregistrements pour {yday}: {cnt}")

    context["ti"].xcom_push(key="row_count", value=int(cnt))
    context["ti"].xcom_push(key="window_start", value=start.isoformat())
    context["ti"].xcom_push(key="window_end", value=end.isoformat())

    if cnt < DEFAULT_MIN_ROWS:
        # push un flag pour l'alerte
        context["ti"].xcom_push(key="empty_alert", value=f"Données insuffisantes: {cnt} < {DEFAULT_MIN_ROWS}")
        raise AirflowFailException(f"Moins de {DEFAULT_MIN_ROWS} enregistrements pour {yday} (={cnt}).")

# ------------------------------
# Helpers DataFrame
# ------------------------------
def load_prices_df(hook: PostgresHook, start: datetime, end: datetime) -> pd.DataFrame:
    load_data_libraries()
    sql = """
        SELECT crypto_id, symbol, price_usd, volume_24h, price_change_24h, "timestamp"
        FROM crypto_prices
        WHERE "timestamp" >= %(start)s AND "timestamp" < %(end)s
          AND price_usd IS NOT NULL
    """
    df = hook.get_pandas_df(sql, parameters={"start": start, "end": end})
    if df.empty:
        return df
    # conversions
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    df["price_usd"] = pd.to_numeric(df["price_usd"], errors="coerce")
    df["volume_24h"] = pd.to_numeric(df["volume_24h"], errors="coerce").fillna(0)
    df["price_change_24h"] = pd.to_numeric(df["price_change_24h"], errors="coerce")
    # normalisation id/symbol
    df["crypto_id"] = df["crypto_id"].astype(str).str.lower()
    df["symbol"] = df["symbol"].astype(str).str.upper()
    return df.dropna(subset=["price_usd"])

# ------------------------------
# Tâche 2: Calcul statistiques quotidiennes
# ------------------------------
def compute_daily_statistics(**context):
    yday, start, end = analysis_bounds(context)
    hook = PostgresHook(CONN_ID)
    df = load_prices_df(hook, start, end)
    if df.empty:
        raise AirflowFailException("Aucune donnée pour calculer les statistiques quotidiennes.")

    # Stats par crypto
    g = df.groupby(["crypto_id"], as_index=False)
    stats = g.agg(
        avg_price=("price_usd", "mean"),
        min_price=("price_usd", "min"),
        max_price=("price_usd", "max"),
        avg_volume=("volume_24h", "mean"),
        avg_change_24h=("price_change_24h", "mean"),
        median_price=("price_usd", "median"),
        volatility=("price_usd", "std"),
        observation_count=("price_usd", "count"),
    )
    stats["date"] = yday
    stats["avg_price"] = stats["avg_price"].round(8)
    stats["min_price"] = stats["min_price"].round(8)
    stats["max_price"] = stats["max_price"].round(8)
    stats["volatility"] = stats["volatility"].fillna(0).round(2)

    # Top 10 par performance (variation intrajournalière si timestamps multiples)
    # On approxime via première/dernière observation de la journée
    df_sorted = df.sort_values(["crypto_id", "timestamp"])
    first = df_sorted.groupby("crypto_id").first(numeric_only=False)["price_usd"]
    last = df_sorted.groupby("crypto_id").last(numeric_only=False)["price_usd"]
    perf = (last - first) / first * 100.0
    top10 = perf.sort_values(ascending=False).head(10)
    top10_list = [{"crypto_id": k, "perf_pct": float(v)} for k, v in top10.items()]

    # Upsert vers daily_crypto_stats
    upsert_sql = """
        INSERT INTO daily_crypto_stats
            (date, crypto_id, avg_price, min_price, max_price, avg_volume,
             avg_change_24h, median_price, volatility, observation_count)
        VALUES (%(date)s, %(crypto_id)s, %(avg_price)s, %(min_price)s, %(max_price)s,
                %(avg_volume)s, %(avg_change_24h)s, %(median_price)s, %(volatility)s,
                %(observation_count)s)
        ON CONFLICT (date, crypto_id) DO UPDATE
        SET avg_price = EXCLUDED.avg_price,
            min_price = EXCLUDED.min_price,
            max_price = EXCLUDED.max_price,
            avg_volume = EXCLUDED.avg_volume,
            avg_change_24h = EXCLUDED.avg_change_24h,
            median_price = EXCLUDED.median_price,
            volatility = EXCLUDED.volatility,
            observation_count = EXCLUDED.observation_count;
    """
    rows = stats.to_dict(orient="records")
    connection = hook.get_conn()
    try:
        with connection.cursor() as cursor:
            cursor.executemany(upsert_sql, rows)
        connection.commit()
    finally:
        connection.close()

    # Push XCom
    context["ti"].xcom_push(key="daily_stats_count", value=int(len(stats)))
    context["ti"].xcom_push(key="top10_perf", value=top10_list)

# ------------------------------
# Indicateurs techniques helpers
# ------------------------------
def rsi_simplified(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0).rolling(period, min_periods=period).mean()
    loss = -delta.clip(upper=0).rolling(period, min_periods=period).mean()
    rs = gain / (loss.replace(0, np.nan))
    rsi = 100 - (100 / (1 + rs))
    return rsi.fillna(50)

def sma(series: pd.Series, window: int) -> pd.Series:
    return series.rolling(window, min_periods=window).mean()

# ------------------------------
# Tâche 3: Analyse de tendances
# ------------------------------
def analyze_market_trends(**context):
    yday, start, end = analysis_bounds(context)
    hook = PostgresHook(CONN_ID)

    # Charger 10 jours pour détecter tendances 3+ jours
    start10 = start - timedelta(days=9)
    df = load_prices_df(hook, start10, end)
    if df.empty:
        raise AirflowFailException("Aucune donnée pour l'analyse des tendances.")

    # Hausse 3+ jours (clôture quotidienne = dernier prix de la journée)
    df["date"] = df["timestamp"].dt.date
    close = (df.sort_values(["crypto_id", "timestamp"])
               .groupby(["crypto_id", "date"])
               .last(numeric_only=False)["price_usd"]
               .unstack("date").sort_index(axis=1))
    # variation jour/jour
    close_diff = close.diff(axis=1)
    # séquences de hausses consécutives
    increasing = (close_diff > 0).astype(int)
    streaks = increasing.apply(lambda row: int(max(_streak_lengths(row.values))), axis=1)
    rising_3d = streaks[streaks >= 3].index.tolist()

    # Corrélations (BTC vs Altcoins) sur la fenêtre
    pivot = (df.pivot_table(index="timestamp", columns="crypto_id", values="price_usd")
               .sort_index()
               .ffill()
               .pct_change())
    corr = pivot.corr(min_periods=30)
    btc_corr = corr.get("bitcoin", pd.Series(dtype=float)).drop(labels=["bitcoin"], errors="ignore")
    top_corr = btc_corr.sort_values(ascending=False).head(10).dropna()
    low_corr = btc_corr.sort_values(ascending=True).head(10).dropna()

    # Indicateurs techniques journaliers (RSI + SMA 7/21) basés sur close
    rsi_df = close.apply(rsi_simplified, period=14, axis=1)
    sma7 = close.apply(lambda s: s.rolling(7, min_periods=5).mean(), axis=1)
    sma21 = close.apply(lambda s: s.rolling(21, min_periods=10).mean(), axis=1)

    # Persist minimal (facultatif) : on peut garder en XCom
    ti = context["ti"]
    ti.xcom_push(key="rising_3d", value=rising_3d)
    ti.xcom_push(key="btc_top_corr", value=[{"crypto_id": k, "corr": float(v)} for k, v in top_corr.items()])
    ti.xcom_push(key="btc_low_corr", value=[{"crypto_id": k, "corr": float(v)} for k, v in low_corr.items()])

def _streak_lengths(arr):
    # calcule les longueurs de séquences de 1 consécutifs
    maxlen = 0
    cur = 0
    for v in arr:
        if v == 1:
            cur += 1
            maxlen = max(maxlen, cur)
        else:
            cur = 0
    return [maxlen]

# ------------------------------
# Tâche 4: Génération du rapport (CSV + graphiques)
# ------------------------------
def generate_market_report(**context):
    yday, start, end = analysis_bounds(context)
    report_base = f"market_report_{yday.isoformat()}"
    csv_path = os.path.join(REPORT_DIR, f"{report_base}.csv")
    fig_price_path = os.path.join(REPORT_DIR, f"{report_base}_prices.png")
    fig_vol_path = os.path.join(REPORT_DIR, f"{report_base}_volumes.png")

    hook = PostgresHook(CONN_ID)
    df = load_prices_df(hook, start, end)
    load_plot_library()
    if df.empty:
        raise AirflowFailException("Aucune donnée pour générer le rapport.")

    # CSV: agrégation simple (moyenne/volume par crypto)
    agg = (df.groupby(["crypto_id", "symbol"], as_index=False)
             .agg(avg_price=("price_usd", "mean"),
                  min_price=("price_usd", "min"),
                  max_price=("price_usd", "max"),
                  total_volume=("volume_24h", "sum")))
    agg.to_csv(csv_path, index=False)

    # Graphiques
    # 1) Evolution des prix (BTC + top 4 volumes)
    top_vol = (df.groupby("crypto_id")["volume_24h"].sum()
                 .sort_values(ascending=False).head(4).index.tolist())
    focus = ["bitcoin"] + [cid for cid in top_vol if cid != "bitcoin"]
    focus = list(dict.fromkeys(focus))  # unique, ordre préservé
    plt.figure(figsize=(10, 5))
    for cid in focus:
        sub = df[df["crypto_id"] == cid].sort_values("timestamp")
        if sub.empty:
            continue
        plt.plot(sub["timestamp"].dt.tz_convert(None), sub["price_usd"], label=cid)
    plt.title(f"Évolution des prix ({yday.isoformat()})")
    plt.xlabel("Heure (UTC)")
    plt.ylabel("Prix USD")
    plt.legend()
    plt.tight_layout()
    plt.savefig(fig_price_path)
    plt.close()

    # 2) Volumes agrégés top 10
    vol10 = (df.groupby("crypto_id")["volume_24h"].sum()
               .sort_values(ascending=False).head(10))
    plt.figure(figsize=(10, 5))
    vol10.plot(kind="bar")
    plt.title(f"Volumes 24h top 10 ({yday.isoformat()})")
    plt.xlabel("Crypto")
    plt.ylabel("Volume 24h (USD)")
    plt.tight_layout()
    plt.savefig(fig_vol_path)
    plt.close()

    # XCom: chemins + quelques métriques
    ti = context["ti"]
    ti.xcom_push(key="report_csv_path", value=csv_path)
    ti.xcom_push(key="report_price_plot", value=fig_price_path)
    ti.xcom_push(key="report_volume_plot", value=fig_vol_path)
    ti.xcom_push(key="report_rows", value=int(len(agg)))

# ------------------------------
# Tâche 5: Notification
# ------------------------------
def send_report_notification(**context):
    ti = context["ti"]
    yday, _, _ = analysis_bounds(context)

    row_count = ti.xcom_pull(key="row_count", task_ids="check_data_availability") or 0
    stats_count = ti.xcom_pull(key="daily_stats_count", task_ids="compute_daily_statistics") or 0
    top10 = ti.xcom_pull(key="top10_perf", task_ids="compute_daily_statistics") or []
    rising = ti.xcom_pull(key="rising_3d", task_ids="analyze_market_trends") or []
    btc_top_corr = ti.xcom_pull(key="btc_top_corr", task_ids="analyze_market_trends") or []
    btc_low_corr = ti.xcom_pull(key="btc_low_corr", task_ids="analyze_market_trends") or []
    csv_path = ti.xcom_pull(key="report_csv_path", task_ids="generate_market_report")
    fig_price_path = ti.xcom_pull(key="report_price_plot", task_ids="generate_market_report")
    fig_vol_path = ti.xcom_pull(key="report_volume_plot", task_ids="generate_market_report")
    rep_rows = ti.xcom_pull(key="report_rows", task_ids="generate_market_report")

    subject = f"[Crypto] Rapport quotidien {yday.isoformat()} — {rep_rows} lignes"
    body = f"""
Rapport quotidien généré pour {yday.isoformat()}.

• Lignes sources (hier) : {row_count}
• Statistiques calculées pour : {stats_count} cryptos
• Top 3 performances : {json.dumps(top10[:3], ensure_ascii=False)}
• Cryptos en hausse continue (≥3 jours) : {', '.join(rising[:10]) if rising else 'aucune'}
• Corrélations max avec BTC (top 5) : {json.dumps(btc_top_corr[:5], ensure_ascii=False)}
• Corrélations min avec BTC (top 5) : {json.dumps(btc_low_corr[:5], ensure_ascii=False)}

Fichiers exportés :
- CSV : {csv_path}
- Graph prix : {fig_price_path}
- Graph volumes : {fig_vol_path}
""".strip()

    # S'il y a un email configuré, envoi via SMTP Airflow
    if REPORT_NOTIFY_EMAIL:
        try:
            send_email_smtp(to=REPORT_NOTIFY_EMAIL, subject=subject, html_content=f"<pre>{body}</pre>")
            logging.info("Notification email envoyée.")
        except Exception as e:
            logging.warning(f"Échec envoi email: {e}")
    else:
        logging.info("Aucun email configuré (Variable REPORT_NOTIFY_EMAIL). Log uniquement.")
        logging.info("\n" + body)

# ------------------------------
# DAG
# ------------------------------
default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),  # 2 min, puis backoff exponentiel activé ci-dessous
    "email_on_failure": False,
    "email_on_retry": False,
    "sla": timedelta(hours=2),            # SLA 2h
}

with DAG(
    dag_id="daily_crypto_analysis",
    description="ETL quotidien: check → stats → tendances → rapport → notification",
    schedule_interval="0 1 * * *",   # tous les jours à 01:00 (UTC)
    start_date=datetime(2026, 8, 30),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["crypto", "daily"],
) as dag:

    t_check = PythonOperator(
        task_id="check_data_availability",
        python_callable=check_data_availability,
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=30),
    )

    t_stats = PythonOperator(
        task_id="compute_daily_statistics",
        python_callable=compute_daily_statistics,
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=30),
    )

    t_trends = PythonOperator(
        task_id="analyze_market_trends",
        python_callable=analyze_market_trends,
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=30),
    )

    t_report = PythonOperator(
        task_id="generate_market_report",
        python_callable=generate_market_report,
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=30),
    )

    t_notify = PythonOperator(
        task_id="send_report_notification",
        python_callable=send_report_notification,
        trigger_rule=TriggerRule.ALL_SUCCESS,
        execution_timeout=timedelta(minutes=30),
    )

    # Orchestration (schéma demandé)
    # [Vérification données] → [Calcul stats] → [Analyse tendances] → [Export rapport] → [Envoi email]
    t_check >> t_stats >> t_trends >> t_report >> t_notify
