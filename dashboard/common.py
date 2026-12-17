"""Fonctions partagées par toutes les pages du dashboard : lecture HDFS, formats, graphiques."""
import json
import os

import pandas as pd
import requests
import streamlit as st
from streamlit.components.v1 import declare_component

NAMENODE = os.environ.get("NAMENODE_URL", "http://namenode:9870")
WEBHDFS = f"{NAMENODE}/webhdfs/v1"
DASHBOARD = "/chess/analytics/dashboard"

# Couleurs : une seule couleur pour les séries simples, un code fixe pour les résultats.
BLUE = "#257de0"
BLUE_LIGHT = "#9dc8f7"
RESULT_COLORS = {"Blancs": "#257de0", "Nulles": "#a3a3a3", "Noirs": "#f47230"}
# Ordre et couleur fixes des cadences sur toutes les pages.
SPEEDS = ["UltraBullet", "Bullet", "Blitz", "Rapide", "Classique", "Correspondance"]
SPEED_COLORS = {"UltraBullet": "#ee7fac", "Bullet": "#257de0", "Blitz": "#f47230",
                "Rapide": "#00b894", "Classique": "#6a4ce2", "Correspondance": "#f2a600"}
# Couleurs des séries quand on compare plusieurs éléments (ouvertures...), dans cet ordre.
CATEGORICAL = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2",
               "#ec4647"]
# Échelle divergente : orange (les noirs gagnent plus) -> gris (50 %) -> bleu (les blancs).
DIVERGING = [[0, "#f47230"], [0.5, "#ececec"], [1, "#257de0"]]
FONT = dict(family="Inter, system-ui, sans-serif", size=13)
GRID = "rgba(128,128,128,0.18)"
NO_TOOLBAR = {"displayModeBar": False}

# Échiquier interactif de la page Entraînement (composant HTML/JS du dossier board/).
# Il doit être déclaré dans un module importé, pas dans le fichier d'une page.
chessboard = declare_component("chessboard",
                               path=os.path.join(os.path.dirname(os.path.abspath(__file__)), "board"))

# Commandes à lancer quand un agrégat manque.
JOBS = {
    "build_dashboard": "docker compose exec spark-master spark-submit "
                       "/home/jovyan/work/jobs/build_dashboard.py",
    "build_time_stats": "docker compose exec spark-master spark-submit "
                        "/home/jovyan/work/jobs/build_time_stats.py --fraction 0.02",
}


# --------------------------------------------------------------------------
# Lecture des agrégats dans HDFS
# --------------------------------------------------------------------------

@st.cache_data(ttl=300, show_spinner=False)
def load(name):
    """Lit les fichiers part-*.json écrits par Spark dans HDFS (une ligne JSON par enregistrement)."""
    folder = f"{WEBHDFS}{DASHBOARD}/{name}"
    files = requests.get(folder, params={"op": "LISTSTATUS"}, timeout=10)
    files.raise_for_status()
    parts = [f["pathSuffix"] for f in files.json()["FileStatuses"]["FileStatus"]
             if f["pathSuffix"].startswith("part-")]
    rows = []
    for part in parts:
        # Le NameNode redirige vers le DataNode qui détient le bloc.
        resp = requests.get(f"{folder}/{part}", params={"op": "OPEN"}, timeout=30)
        resp.raise_for_status()
        rows += [json.loads(line) for line in resp.text.splitlines() if line]
    return pd.DataFrame(rows)


def load_or_stop(names, job="build_dashboard"):
    """Charge plusieurs agrégats ; affiche la commande à lancer et arrête la page s'il en manque."""
    try:
        return [load(name) for name in names]
    except (requests.RequestException, KeyError) as err:
        st.error("Agrégats introuvables dans HDFS. Lancez d'abord :\n\n"
                 f"`{JOBS[job]}`")
        st.caption(f"Détail : {err}")
        st.stop()


# --------------------------------------------------------------------------
# Filtres communs (définis dans app.py, dans la barre latérale)
# --------------------------------------------------------------------------

def selected_speeds():
    return st.session_state.get("speeds", SPEEDS)


def selected_levels():
    return st.session_state.get("levels", (600, 2400))


def apply_filters(df, level_column="elo_bucket"):
    """Garde les cadences et les niveaux choisis dans la barre latérale."""
    low, high = selected_levels()
    df = df[df["speed"].isin(selected_speeds())]
    if level_column in df.columns:
        df = df[df[level_column].between(low, high)]
    return df


# --------------------------------------------------------------------------
# Formats
# --------------------------------------------------------------------------

def fr(n, decimals=0):
    """Nombre au format français : espace pour les milliers, virgule décimale."""
    return f"{n:,.{decimals}f}".replace(",", " ").replace(".", ",")


def pct(x, decimals=1):
    return f"{fr(x * 100, decimals)} %"


def level_label(bucket):
    """Tranche d'Elo -> texte : 600 -> '< 800', 1200 -> '1200-1399', 2400 -> '2400+'."""
    bucket = int(bucket)
    if bucket <= 600:
        return "< 800"
    if bucket >= 2400:
        return "2400+"
    return f"{bucket}-{bucket + 199}"


def add_rates(df):
    """Ajoute les taux de victoire des blancs, de nulles et de victoire des noirs (0 à 1)."""
    df = df.copy()
    df["white_rate"] = df["white_wins"] / df["games"]
    df["draw_rate"] = df["draws"] / df["games"]
    df["black_rate"] = df["black_wins"] / df["games"]
    return df


def sum_results(df, by):
    """Regroupe par `by` en additionnant les compteurs de résultats, puis calcule les taux."""
    counts = ["games", "white_wins", "draws", "black_wins"]
    return add_rates(df.groupby(by, as_index=False)[counts].sum())


# --------------------------------------------------------------------------
# Mise en forme des graphiques Plotly
# --------------------------------------------------------------------------

def base_layout(fig, height, legend=False):
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=8, b=8), font=FONT,
                      separators=", ", showlegend=legend, hoverlabel=dict(font=FONT),
                      bargap=0.3, legend=dict(orientation="h", y=1.08, x=0, title=None))
    fig.update_xaxes(showgrid=False, zeroline=False)
    fig.update_yaxes(gridcolor=GRID, zeroline=False)
    return fig


def show(fig):
    st.plotly_chart(fig, width="stretch", config=NO_TOOLBAR)


# --------------------------------------------------------------------------
# Lecture de Kafka (pages Live et Cluster)
# --------------------------------------------------------------------------

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")


def kafka_consumer():
    from confluent_kafka import Consumer  # importé ici : seules deux pages en ont besoin
    return Consumer({"bootstrap.servers": KAFKA, "group.id": "dashboard",
                     "enable.auto.commit": False, "socket.timeout.ms": 3000})


def kafka_offsets(consumer, topic):
    """Premier et dernier offset de chaque partition du topic ; {} si le topic n'existe pas."""
    from confluent_kafka import TopicPartition
    meta = consumer.list_topics(topic, timeout=3)
    if topic not in meta.topics or meta.topics[topic].error is not None:
        return {}
    return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=3)
            for p in meta.topics[topic].partitions}


def read_last_messages(topic, count):
    """Renvoie les `count` derniers messages JSON du topic (liste de dict), sans les consommer.

    Lève une exception si Kafka n'est pas joignable.
    """
    from confluent_kafka import TopicPartition
    consumer = kafka_consumer()
    try:
        offsets = kafka_offsets(consumer, topic)
        todo = {p: high for p, (low, high) in offsets.items() if high > low}
        if not todo:
            return []
        # On se place `count` messages avant la fin de chaque partition.
        consumer.assign([TopicPartition(topic, p, max(offsets[p][0], high - count))
                         for p, high in todo.items()])
        messages = []
        while todo:
            msg = consumer.poll(2)
            if msg is None:
                break
            if msg.error():
                continue
            messages.append(json.loads(msg.value()))
            if msg.offset() >= todo.get(msg.partition(), 0) - 1:
                todo.pop(msg.partition(), None)
        return messages
    finally:
        consumer.close()
