"""Dashboard des parties Lichess : lit dans HDFS les agrégats produits par build_dashboard.py."""
import json
import os

import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st

WEBHDFS = os.environ.get("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
DASHBOARD = "/chess/analytics/dashboard"

BLUE = "#257de0"          # couleur unique des séries
BLUE_LIGHT = "#9dc8f7"    # jour incomplet
FONT = dict(family="Inter, system-ui, sans-serif", size=13)

st.set_page_config(page_title="Parties Lichess", page_icon="♟", layout="wide")


@st.cache_data(ttl=300, show_spinner=False)
def load(name):
    """Lit le fichier part-*.json écrit par Spark dans HDFS (une ligne JSON par enregistrement)."""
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


def fr(n, decimals=0):
    """Nombre au format français : espace fine pour les milliers, virgule décimale."""
    text = f"{n:,.{decimals}f}".replace(",", " ").replace(".", ",")
    return text


def pct(x, decimals=1):
    return f"{fr(x * 100, decimals)} %"


def base_layout(fig, height):
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=8, b=8), font=FONT,
                      separators=", ", showlegend=False,
                      hoverlabel=dict(font=FONT), bargap=0.3)
    fig.update_xaxes(showgrid=False, zeroline=False)
    fig.update_yaxes(gridcolor="rgba(128,128,128,0.18)", zeroline=False)
    return fig


def daily_chart(daily):
    colors = [BLUE if c else BLUE_LIGHT for c in daily["complete"]]
    custom = list(zip(daily["avg_elo"].map(lambda v: fr(v)),
                      daily["draw_rate"].map(pct),
                      daily["complete"].map(lambda c: "" if c else "<br><i>Journée incomplète</i>")))
    fig = go.Figure(go.Bar(
        x=daily["date"], y=daily["games"], marker=dict(color=colors, cornerradius=4),
        customdata=custom,
        hovertemplate="<b>%{x|%d/%m/%Y}</b><br>%{y:,} parties<br>"
                      "Elo moyen %{customdata[0]}<br>Nulles %{customdata[1]}"
                      "%{customdata[2]}<extra></extra>"))
    half_day = pd.Timedelta(hours=12)
    fig.update_xaxes(tickformat="%d/%m", dtick=86400000,
                     range=[daily["date"].min() - half_day, daily["date"].max() + half_day])
    fig.update_yaxes(tickformat="~s", title=None)
    return base_layout(fig, 340)


def hbar_chart(labels, values, shares, hover):
    fig = go.Figure(go.Bar(
        y=labels, x=values, orientation="h",
        marker=dict(color=BLUE, cornerradius=4),
        text=[pct(s) for s in shares], textposition="outside", cliponaxis=False,
        customdata=hover, hovertemplate="%{customdata}<extra></extra>"))
    fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
    # Marge à droite pour que le pourcentage de la plus grande barre reste visible.
    fig.update_xaxes(tickformat="~s", showgrid=True, gridcolor="rgba(128,128,128,0.18)",
                     range=[0, max(values) * 1.3])
    return base_layout(fig, 40 + 32 * len(labels))


def main():
    try:
        kpis = load("kpis").iloc[0]
        daily = load("daily")
        speeds = load("speeds")
        time_controls = load("time_controls")
    except (requests.RequestException, KeyError, IndexError) as err:
        st.error("Agrégats introuvables dans HDFS. Lancez d'abord :\n\n"
                 "`docker compose exec spark-master spark-submit "
                 "/home/jovyan/work/jobs/build_dashboard.py`")
        st.caption(f"Détail : {err}")
        return

    daily["date"] = pd.to_datetime(daily["date"])
    first, last = pd.to_datetime(kpis["first_date"]), pd.to_datetime(kpis["last_date"])

    st.title("Parties classées Lichess")
    st.caption(f"Du {first:%d/%m/%Y} au {last:%d/%m/%Y} · données importées dans HDFS, "
               "agrégées avec Spark")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Parties au total", fr(kpis["total_games"]))
    c2.metric("Elo moyen", fr(kpis["avg_elo"]),
              help="Moyenne des Elo des deux joueurs, sur toutes les parties.")
    c3.metric("Parties nulles", pct(kpis["draw_rate"]))
    c4.metric("Parties par jour", fr(kpis["games_per_day"]),
              help=f"Moyenne sur les {kpis['complete_days']} journées complètes.")

    st.subheader("Évolution du nombre de parties")
    st.plotly_chart(daily_chart(daily), use_container_width=True,
                    config={"displayModeBar": False})
    if not daily["complete"].all():
        st.caption("Barre claire : journée incomplète, ses parties ne sont pas toutes importées.")

    left, right = st.columns(2)
    with left:
        st.subheader("Cadences les plus jouées")
        hover = [f"<b>{r.speed}</b><br>{fr(r.games)} parties ({pct(r.share)})<br>"
                 f"Elo moyen {fr(r.avg_elo)}<br>Nulles {pct(r.draw_rate)}"
                 for r in speeds.itertuples()]
        st.plotly_chart(hbar_chart(speeds["speed"], speeds["games"], speeds["share"], hover),
                        use_container_width=True, config={"displayModeBar": False})
    with right:
        st.subheader("Contrôles de temps les plus joués")
        labels = [f"{r.label} · {r.speed}" for r in time_controls.itertuples()]
        hover = [f"<b>{r.label}</b> ({r.speed})<br>{fr(r.games)} parties ({pct(r.share)})"
                 for r in time_controls.itertuples()]
        st.plotly_chart(hbar_chart(labels, time_controls["games"], time_controls["share"], hover),
                        use_container_width=True, config={"displayModeBar": False})
        st.caption("Minutes par joueur + secondes ajoutées à chaque coup.")

    with st.expander("Voir les données"):
        st.dataframe(daily.assign(date=daily["date"].dt.strftime("%d/%m/%Y")),
                     hide_index=True, use_container_width=True)
        st.dataframe(speeds, hide_index=True, use_container_width=True)
        st.dataframe(time_controls, hide_index=True, use_container_width=True)


main()
