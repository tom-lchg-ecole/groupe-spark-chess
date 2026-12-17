"""Performance du cluster : stockage HDFS, durée des jobs Spark et débit de Kafka.

Sources : API REST du NameNode (WebHDFS et JMX), API REST de Spark History, offsets Kafka.
"""
import os
import time

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

from common import (CATEGORICAL, NAMENODE, WEBHDFS, base_layout, fr, kafka_consumer,
                    kafka_offsets, load, read_last_messages, show)

SPARK_HISTORY = os.environ.get("SPARK_HISTORY_URL", "http://spark-history:18080")
GB = 1024 ** 3
FOLDERS = {"/chess/raw": "Données brutes", "/chess/analytics": "Agrégats",
           "/chess/processed": "Coups live", "/chess/spark-events": "Journaux Spark"}

st.title("Performance du cluster")


def gb(n):
    """Taille lisible : Go au-dessus d'1 Go, sinon Mo."""
    if n >= GB:
        return f"{fr(n / GB, 1)} Go"
    return f"{fr(n / 1024 ** 2, 1)} Mo"


# --------------------------------------------------------------------------
# HDFS
# --------------------------------------------------------------------------

@st.cache_data(ttl=30, show_spinner=False)
def hdfs_state():
    jmx = requests.get(f"{NAMENODE}/jmx", timeout=5,
                       params={"qry": "Hadoop:service=NameNode,name=FSNamesystemState"})
    state = jmx.json()["beans"][0]
    folders = []
    for path, label in FOLDERS.items():
        resp = requests.get(f"{WEBHDFS}{path}", params={"op": "GETCONTENTSUMMARY"}, timeout=10)
        if resp.ok:
            summary = resp.json()["ContentSummary"]
            folders.append({"Dossier": path, "Contenu": label, "Fichiers": summary["fileCount"],
                            "Taille": summary["length"], "Avec réplication": summary["spaceConsumed"]})
    return state, pd.DataFrame(folders)


st.subheader("Stockage HDFS")
try:
    state, folders = hdfs_state()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("DataNodes actifs", state["NumLiveDataNodes"])
    raw = folders[folders["Dossier"] == "/chess/raw"]
    c2.metric("Données brutes", gb(raw["Taille"].sum()) if not raw.empty else "-",
              help="Taille des fichiers Parquet importés, avant réplication.")
    c3.metric("Espace utilisé", gb(state["CapacityUsed"]),
              help="Chaque bloc est copié sur les deux DataNodes (réplication 2).")
    c4.metric("Remplissage des disques", f"{fr(state['CapacityUsed'] / state['CapacityTotal'] * 100)} %",
              help=f"Capacité totale : {gb(state['CapacityTotal'])}")
    st.dataframe(folders.assign(**{"Taille": folders["Taille"].map(gb),
                                   "Avec réplication": folders["Avec réplication"].map(gb)}),
                 hide_index=True, width="stretch")
except (requests.RequestException, KeyError, IndexError) as err:
    st.warning(f"HDFS n'est pas joignable ({err}).")

# --------------------------------------------------------------------------
# Spark : durée des jobs, comparaison 1 / 2 workers
# --------------------------------------------------------------------------

@st.cache_data(ttl=30, show_spinner=False)
def spark_applications():
    apps = requests.get(f"{SPARK_HISTORY}/api/v1/applications", params={"limit": 100},
                        timeout=10).json()
    rows = []
    for app in apps:
        attempt = app["attempts"][-1]
        if not attempt.get("completed"):
            continue
        path = f"{app['id']}/{attempt['attemptId']}" if attempt.get("attemptId") else app["id"]
        executors = requests.get(f"{SPARK_HISTORY}/api/v1/applications/{path}/allexecutors",
                                 timeout=10).json()
        executors = [e for e in executors if e["id"] != "driver"]
        rows.append({"job": app["name"],
                     "start": pd.to_datetime(attempt["startTime"].replace("GMT", "")),
                     "duration_s": attempt["duration"] / 1000,
                     # En mode standalone, chaque worker lance un executor pour l'application.
                     "workers": len({e["hostPort"].split(":")[0] for e in executors}),
                     "cores": sum(e["totalCores"] for e in executors)})
    return pd.DataFrame(rows)


st.subheader("Jobs Spark terminés")
try:
    apps = spark_applications()
except (requests.RequestException, ValueError, KeyError) as err:
    apps = None
    st.warning(f"Spark History n'est pas joignable ({err}).")

if apps is not None and apps.empty:
    st.info("Aucun job terminé dans Spark History pour l'instant.")
elif apps is not None:
    apps = apps.sort_values("start")
    apps["minutes"] = apps["duration_s"] / 60
    apps["workers"] = apps["workers"].astype(str) + " worker(s)"
    # Dernier lancement de chaque job, pour chaque nombre de workers.
    latest = apps.groupby(["job", "workers"]).tail(1)
    fig = px.bar(latest, x="minutes", y="job", color="workers", orientation="h", barmode="group",
                 color_discrete_sequence=CATEGORICAL,
                 custom_data=["start", "cores"])
    fig.update_traces(marker_cornerradius=4,
                      hovertemplate="<b>%{y}</b><br>%{x:.1f} min<br>"
                                    "Lancé le %{customdata[0]|%d/%m %H:%M}<br>"
                                    "%{customdata[1]} cœurs<extra></extra>")
    fig.update_xaxes(title="Durée (minutes)", showgrid=True)
    fig.update_yaxes(title=None)
    show(base_layout(fig, 80 + 40 * len(latest),
                     legend=True))
    st.caption("Pour comparer, relancez un job après `docker compose up -d --scale spark-worker=2`. "
               "Chaque barre est le dernier lancement ; le tableau garde tout l'historique.")

    # Débit du job principal : parties traitées par seconde.
    try:
        total_games = load("kpis").iloc[0]["total_games"]
        main_job = apps[apps["job"] == "lichess-build-dashboard"]
        if not main_job.empty:
            last = main_job.iloc[-1]
            c1, c2, c3 = st.columns(3)
            c1.metric("Parties traitées par build_dashboard", fr(total_games))
            c2.metric("Durée du dernier calcul", f"{fr(last['minutes'], 1)} min")
            c3.metric("Débit", f"{fr(total_games / last['duration_s'])} parties/s",
                      help=f"Avec {last['workers']} et {last['cores']} cœurs.")
    except (requests.RequestException, KeyError):
        pass

    with st.expander("Historique des jobs"):
        st.dataframe(apps.assign(start=apps["start"].dt.strftime("%d/%m %H:%M"),
                                 minutes=apps["minutes"].round(1))
                     .drop(columns="duration_s")
                     .rename(columns={"job": "Job", "start": "Lancé le", "minutes": "Minutes",
                                      "workers": "Workers", "cores": "Cœurs"}),
                     hide_index=True, width="stretch")

# --------------------------------------------------------------------------
# Kafka
# --------------------------------------------------------------------------

st.subheader("Kafka")
try:
    consumer = kafka_consumer()
    try:
        counts = {topic: sum(high - low for low, high in kafka_offsets(consumer, topic).values())
                  for topic in ["lichess-tv", "lichess-predictions"]}
    finally:
        consumer.close()
    recent = read_last_messages("lichess-tv", 500)
    now_ms = time.time() * 1000
    last_minute = sum(1 for m in recent if now_ms - (m.get("received_at") or 0) < 60_000)

    c1, c2, c3 = st.columns(3)
    c1.metric("Coups reçus de Lichess TV", fr(counts["lichess-tv"]),
              help="Messages conservés dans le topic lichess-tv.")
    c2.metric("Prédictions publiées", fr(counts["lichess-predictions"]),
              help="Messages écrits par Spark Streaming dans lichess-predictions.")
    c3.metric("Messages par minute", fr(last_minute),
              help="Coups reçus pendant la dernière minute (une partie TV à la fois).")
except Exception as err:   # Kafka n'est démarré qu'avec le profil realtime
    st.info("Kafka n'est pas démarré : `docker compose --profile realtime up -d`")
    st.caption(f"Détail : {err}")
