"""Gestion du temps : défaites au temps, durée des parties et consommation de la pendule."""
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

from common import (JOBS, SPEED_COLORS, SPEEDS, apply_filters, base_layout, fr,
                    level_label, load, load_or_stop, pct, show)

terminations, levels = load_or_stop(["terminations", "levels"])

st.title("Gestion du temps")

terminations = apply_filters(terminations)
levels = apply_filters(levels)
if terminations.empty:
    st.info("Aucune partie ne correspond aux filtres choisis.")
    st.stop()
speeds = [s for s in SPEEDS if s in set(terminations["speed"])]

# --------------------------------------------------------------------------
# 1. Défaites au temps
# --------------------------------------------------------------------------

by_speed = terminations.pivot_table(index="speed", columns="termination", values="games",
                                    aggfunc="sum", fill_value=0).reindex(speeds)
by_speed["total"] = by_speed.sum(axis=1)
by_speed["rate"] = by_speed.get("Time forfeit", 0) / by_speed["total"]

total = by_speed["total"].sum()
c1, c2 = st.columns(2)
c1.metric("Parties perdues au temps", pct(by_speed.get("Time forfeit", 0).sum() / total))
c2.metric("Parties analysées", fr(total))

left, right = st.columns(2)
with left:
    st.subheader("Quelle cadence produit le plus de défaites au temps ?")
    fig = go.Figure(go.Bar(
        x=by_speed.index, y=by_speed["rate"] * 100,
        marker=dict(color=[SPEED_COLORS[s] for s in by_speed.index], cornerradius=4),
        text=[pct(r) for r in by_speed["rate"]], textposition="outside", cliponaxis=False,
        customdata=by_speed["total"],
        hovertemplate="<b>%{x}</b><br>%{y:.1f} % au temps<br>%{customdata:,} parties"
                      "<extra></extra>"))
    fig.update_yaxes(ticksuffix=" %", title=None, range=[0, by_speed["rate"].max() * 125])
    show(base_layout(fig, 340))

with right:
    st.subheader("Les débutants perdent-ils plus souvent au temps ?")
    lvl = levels.groupby(["speed", "elo_bucket"], as_index=False)[["time_forfeits", "games"]].sum()
    lvl["rate"] = lvl["time_forfeits"] / lvl["games"]
    lvl = lvl.sort_values("elo_bucket")
    lvl["niveau"] = lvl["elo_bucket"].map(level_label)
    fig = px.line(lvl, x="niveau", y="rate", color="speed", markers=True,
                  color_discrete_map=SPEED_COLORS, category_orders={"speed": speeds},
                  custom_data=["speed", "games"])
    fig.update_traces(line_width=2, marker_size=8,
                      hovertemplate="<b>%{customdata[0]}</b> · Elo %{x}<br>%{y:.1%} au temps"
                                    "<br>%{customdata[1]:,} parties<extra></extra>")
    fig.update_yaxes(tickformat=".0%", title=None)
    fig.update_xaxes(title="Elo moyen des deux joueurs")
    show(base_layout(fig, 340, legend=True))

# --------------------------------------------------------------------------
# 2. Statistiques tirées des coups (job build_time_stats.py, sur un échantillon)
# --------------------------------------------------------------------------

try:
    sample, length, clock, think = [load(n) for n in
                                    ["time_sample", "game_length", "clock_usage", "think_time"]]
except (requests.RequestException, KeyError):
    st.info("Les statistiques de pendule ne sont pas encore calculées. Lancez :\n\n"
            f"`{JOBS['build_time_stats']}`")
    st.stop()

sample = sample.iloc[0]
st.divider()
st.caption(f"Les graphiques suivants lisent les pendules dans les coups de "
           f"{fr(sample['games'])} parties tirées au hasard ({pct(sample['fraction'], 0)} "
           "du dataset). Le filtre de niveau ne s'applique qu'au temps par coup.")

length = length[length["speed"].isin(speeds)]
clock = clock[clock["speed"].isin(speeds)]
think = apply_filters(think)

st.subheader("Combien de coups dure une partie ?")
length["share"] = length["games"] / length.groupby("speed")["games"].transform("sum")
fig = px.line(length.sort_values("moves"), x="moves", y="share", color="speed",
              color_discrete_map=SPEED_COLORS, category_orders={"speed": speeds},
              custom_data=["speed", "games"])
fig.update_traces(line_width=2,
                  hovertemplate="<b>%{customdata[0]}</b><br>%{x} coups : %{y:.1%} des parties"
                                "<extra></extra>")
fig.update_xaxes(title="Nombre de coups (150 = 150 et plus)")
fig.update_yaxes(tickformat=".1%", title="Part des parties de la cadence")
show(base_layout(fig, 340, legend=True))

st.subheader("À quel moment les joueurs consomment-ils leur temps ?")
fig = px.line(clock.sort_values("move"), x="move", y="remaining", color="speed",
              color_discrete_map=SPEED_COLORS, category_orders={"speed": speeds},
              custom_data=["speed", "plies"])
fig.update_traces(line_width=2,
                  hovertemplate="<b>%{customdata[0]}</b> · coup %{x}<br>"
                                "%{y:.0%} du temps initial restant<extra></extra>")
fig.update_xaxes(title="Numéro du coup")
fig.update_yaxes(tickformat=".0%", title="Temps restant", range=[0, 1.05])
show(base_layout(fig, 360, legend=True))
st.caption("Moyenne sur les parties encore en cours à ce coup. Avec un incrément, "
           "la pendule peut dépasser 100 %.")

st.subheader("Quel temps de réflexion selon le niveau ?")
think = think.sort_values("elo_bucket")
think["niveau"] = think["elo_bucket"].map(level_label)
# Un petit graphique par cadence : les échelles de temps sont trop différentes pour un seul axe.
fig = px.line(think, x="niveau", y="seconds_per_move", facet_col="speed",
              markers=True, color="speed", color_discrete_map=SPEED_COLORS,
              category_orders={"speed": speeds}, custom_data=["speed", "players"])
fig.update_traces(line_width=2, marker_size=7,
                  hovertemplate="<b>%{customdata[0]}</b> · Elo %{x}<br>"
                                "%{y:.1f} s par coup<extra></extra>")
fig.update_yaxes(matches=None, showticklabels=True, title=None, ticksuffix=" s",
                 rangemode="tozero")
fig.update_xaxes(title=None, tickangle=-45, showticklabels=True)
fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
fig = base_layout(fig, 360)
fig.update_layout(margin=dict(t=30))
show(fig)
st.caption("Temps moyen par coup = (temps initial + incréments − temps restant à la fin) "
           "÷ nombre de coups du joueur.")
