"""Vue d'ensemble : volume de données, résultats, niveau des joueurs et activité."""
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from common import (BLUE, BLUE_LIGHT, GRID, RESULT_COLORS, base_layout, fr, load_or_stop,
                    pct, show)

DAYS = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]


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
    return base_layout(fig, 300)


def hbar_chart(labels, values, shares, hover):
    fig = go.Figure(go.Bar(
        y=labels, x=values, orientation="h",
        marker=dict(color=BLUE, cornerradius=4),
        text=[pct(s) for s in shares], textposition="outside", cliponaxis=False,
        customdata=hover, hovertemplate="%{customdata}<extra></extra>"))
    fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
    # Marge à droite pour que le pourcentage de la plus grande barre reste visible.
    fig.update_xaxes(tickformat="~s", showgrid=True, gridcolor=GRID,
                     range=[0, max(values) * 1.3])
    return base_layout(fig, 40 + 32 * len(labels))


def results_donut(kpis):
    labels = ["Blancs", "Nulles", "Noirs"]
    values = [kpis["white_rate"], kpis["draw_rate"], kpis["black_rate"]]
    fig = go.Figure(go.Pie(
        labels=["Victoire des blancs", "Nulle", "Victoire des noirs"], values=values,
        hole=0.6, sort=False, direction="clockwise",
        marker=dict(colors=[RESULT_COLORS[x] for x in labels],
                    line=dict(color="white", width=2)),
        texttemplate="%{percent:.1%}", textposition="inside",
        insidetextfont=dict(color="white"),
        hovertemplate="%{label} : %{percent:.1%}<extra></extra>"))
    fig = base_layout(fig, 300, legend=True)
    fig.update_layout(legend=dict(orientation="v", x=1, xanchor="left", y=0.5))
    return fig


def elo_histogram(players):
    fig = go.Figure(go.Bar(
        x=players["elo"] + 25, y=players["players"], width=46,
        marker=dict(color=BLUE, cornerradius=2),
        hovertemplate="Elo %{x:.0f} ± 25<br>%{y:,} joueurs<extra></extra>"))
    fig.update_xaxes(title="Elo moyen du joueur sur la période")
    fig.update_yaxes(tickformat="~s", title=None)
    return base_layout(fig, 300)


def activity_heatmap(activity):
    grid = (activity.pivot_table(index="weekday", columns="hour", values="avg_games")
            .reindex(index=range(1, 8), columns=range(24)))
    fig = go.Figure(go.Heatmap(
        z=grid.values, x=[f"{h} h" for h in grid.columns], y=DAYS,
        colorscale=[[0, "#eef5fd"], [1, "#0b4a94"]], xgap=2, ygap=2,
        colorbar=dict(title="Parties", thickness=12),
        hovertemplate="%{y} %{x}<br>%{z:,.0f} parties en moyenne<extra></extra>"))
    fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
    return base_layout(fig, 320)


kpis, daily, speeds, time_controls, activity, players = load_or_stop(
    ["kpis", "daily", "speeds", "time_controls", "activity", "elo_distribution"])
kpis = kpis.iloc[0]
daily["date"] = pd.to_datetime(daily["date"])
first, last = pd.to_datetime(kpis["first_date"]), pd.to_datetime(kpis["last_date"])

st.title("Parties classées Lichess")
st.caption(f"Du {first:%d/%m/%Y} au {last:%d/%m/%Y} · données importées dans HDFS, "
           "agrégées avec Spark · les filtres de la barre latérale ne s'appliquent pas ici")

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Parties au total", fr(kpis["total_games"]))
c2.metric("Joueurs différents", fr(kpis["unique_players"]))
c3.metric("Parties par jour", fr(kpis["games_per_day"]),
          help=f"Moyenne sur les {kpis['complete_days']} journées complètes.")
c4.metric("Elo moyen", fr(kpis["avg_elo"]),
          help="Moyenne des Elo des deux joueurs, sur toutes les parties.")
c5.metric("Elo médian", fr(kpis["median_elo"]),
          help="La moitié des parties ont un Elo moyen inférieur à cette valeur.")

left, right = st.columns([2, 3])
with left:
    st.subheader("Résultats des parties")
    show(results_donut(kpis))
with right:
    st.subheader("Niveau des joueurs")
    show(elo_histogram(players))

st.subheader("Évolution du nombre de parties")
show(daily_chart(daily))
if not daily["complete"].all():
    st.caption("Barre claire : journée incomplète, ses parties ne sont pas toutes importées.")

st.subheader("Quand joue-t-on ?")
show(activity_heatmap(activity))
st.caption("Nombre moyen de parties commencées par heure (UTC), selon le jour de la semaine.")

left, right = st.columns(2)
with left:
    st.subheader("Cadences les plus jouées")
    hover = [f"<b>{r.speed}</b><br>{fr(r.games)} parties ({pct(r.share)})<br>"
             f"Elo moyen {fr(r.avg_elo)}<br>Nulles {pct(r.draw_rate)}"
             for r in speeds.itertuples()]
    show(hbar_chart(speeds["speed"], speeds["games"], speeds["share"], hover))
with right:
    st.subheader("Contrôles de temps les plus joués")
    labels = [f"{r.label} · {r.speed}" for r in time_controls.itertuples()]
    hover = [f"<b>{r.label}</b> ({r.speed})<br>{fr(r.games)} parties ({pct(r.share)})"
             for r in time_controls.itertuples()]
    show(hbar_chart(labels, time_controls["games"], time_controls["share"], hover))
    st.caption("Minutes par joueur + secondes ajoutées à chaque coup.")

with st.expander("Voir les données"):
    st.dataframe(daily.assign(date=daily["date"].dt.strftime("%d/%m/%Y")),
                 hide_index=True, width="stretch")
    st.dataframe(speeds, hide_index=True, width="stretch")
    st.dataframe(time_controls, hide_index=True, width="stretch")
