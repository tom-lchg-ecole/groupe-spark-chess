"""Niveau des joueurs : avantage des blancs, écart d'Elo et points gagnés ou perdus."""
import numpy as np
import plotly.graph_objects as go
import streamlit as st

from common import (BLUE, GRID, RESULT_COLORS, apply_filters, base_layout, fr, level_label,
                    load_or_stop, pct, show, sum_results)

levels, elo_gap = load_or_stop(["levels", "elo_gap"])

st.title("Niveau des joueurs")

levels = apply_filters(levels)
elo_gap = apply_filters(elo_gap)  # pas de colonne de niveau : seul le filtre de cadence compte
if levels.empty or elo_gap.empty:
    st.info("Aucune partie ne correspond aux filtres choisis.")
    st.stop()

# --------------------------------------------------------------------------
# 1. Score observé et score théorique selon l'écart d'Elo
# --------------------------------------------------------------------------

gap = sum_results(elo_gap, "gap").sort_values("gap")
gap["score"] = (gap["white_wins"] + 0.5 * gap["draws"]) / gap["games"]
# Formule Elo : score attendu des blancs quand ils ont `gap` points de plus que les noirs.
gap["expected"] = 1 / (1 + 10 ** (-gap["gap"] / 400))

# Le joueur le moins bien classé gagne : les noirs si gap > 0, les blancs si gap < 0.
gap["upsets"] = np.where(gap["gap"] > 0, gap["black_wins"], gap["white_wins"])
upsets = gap[gap["gap"] != 0].assign(distance=gap["gap"].abs())
upsets = upsets.groupby("distance", as_index=False)[["upsets", "games"]].sum()
upsets["rate"] = upsets["upsets"] / upsets["games"]
over_100 = upsets[upsets["distance"] >= 100]

lvl = sum_results(levels, "elo_bucket").sort_values("elo_bucket")
lvl["niveau"] = lvl["elo_bucket"].map(level_label)

c1, c2, c3 = st.columns(3)
total = lvl["games"].sum()
advantage = (lvl["white_wins"].sum() - lvl["black_wins"].sum()) / total * 100
c1.metric("Avantage des blancs", f"{'+' if advantage >= 0 else '−'}{fr(abs(advantage), 1)} pts",
          help="Victoires des blancs moins victoires des noirs, en points de pourcentage.")
c2.metric("Le moins bien classé gagne",
          pct(over_100["upsets"].sum() / over_100["games"].sum()),
          help="Parties où l'écart d'Elo est d'au moins 100 points.")
c3.metric("Parties nulles", pct(lvl["draws"].sum() / total))

st.subheader("La formule Elo prédit-elle bien les résultats ?")
fig = go.Figure()
fig.add_trace(go.Scatter(
    x=gap["gap"], y=gap["expected"] * 100, name="Score théorique (formule Elo)",
    mode="lines", line=dict(color="#a3a3a3", width=2, dash="dash"),
    hovertemplate="Écart %{x:+} : %{y:.1f} % attendu<extra></extra>"))
fig.add_trace(go.Scatter(
    x=gap["gap"], y=gap["score"] * 100, name="Score réel des blancs",
    mode="lines+markers", line=dict(color=BLUE, width=2), marker=dict(size=8),
    customdata=gap["games"],
    hovertemplate="Écart %{x:+} : %{y:.1f} % obtenu<br>%{customdata:,} parties<extra></extra>"))
fig.update_xaxes(title="Elo des blancs − Elo des noirs", zeroline=True, zerolinecolor=GRID)
fig.update_yaxes(title="Score des blancs", ticksuffix=" %", range=[0, 100])
show(base_layout(fig, 380, legend=True))
st.caption("Score = victoires + ½ nulles. À écart nul, la formule prévoit 50 % : "
           "l'écart entre les deux courbes mesure l'avantage du trait.")

st.subheader("Quand le moins bien classé gagne-t-il ?")
fig = go.Figure(go.Bar(
    x=upsets["distance"], y=upsets["rate"] * 100, marker=dict(color=BLUE, cornerradius=4),
    customdata=upsets["games"],
    hovertemplate="Écart de %{x} points<br>Le moins bien classé gagne %{y:.1f} %"
                  "<br>%{customdata:,} parties<extra></extra>"))
fig.update_xaxes(title="Écart d'Elo entre les deux joueurs")
fig.update_yaxes(title="Victoires du moins bien classé", ticksuffix=" %")
show(base_layout(fig, 320))

# --------------------------------------------------------------------------
# 2. Résultats selon le niveau
# --------------------------------------------------------------------------

st.subheader("Avantage des blancs et nulles selon le niveau")
fig = go.Figure()
for name, column in [("Blancs", "white_rate"), ("Nulles", "draw_rate"), ("Noirs", "black_rate")]:
    fig.add_trace(go.Bar(
        x=lvl["niveau"], y=lvl[column] * 100, name=name,
        marker=dict(color=RESULT_COLORS[name], line=dict(color="white", width=1)),
        customdata=lvl["games"],
        hovertemplate=f"Elo %{{x}}<br>{name} : %{{y:.1f}} %<br>"
                      "%{customdata:,} parties<extra></extra>"))
fig.update_layout(barmode="stack")
fig.update_yaxes(ticksuffix=" %", range=[0, 100], title=None)
fig.update_xaxes(title="Elo moyen des deux joueurs")
show(base_layout(fig, 360, legend=True))

# --------------------------------------------------------------------------
# 3. Points Elo gagnés et perdus
# --------------------------------------------------------------------------

st.subheader("Points Elo gagnés et perdus par partie")
points = levels.groupby("elo_bucket", as_index=False)[
    ["decisive", "winner_diff_sum", "loser_diff_sum"]].sum().sort_values("elo_bucket")
points["gain"] = points["winner_diff_sum"] / points["decisive"]
points["loss"] = points["loser_diff_sum"] / points["decisive"]
points["niveau"] = points["elo_bucket"].map(level_label)

fig = go.Figure()
fig.add_trace(go.Bar(x=points["niveau"], y=points["gain"], name="Gagnant",
                     marker=dict(color="#00b894", cornerradius=4),
                     hovertemplate="Elo %{x}<br>Gagnant : %{y:+.1f} points<extra></extra>"))
fig.add_trace(go.Bar(x=points["niveau"], y=points["loss"], name="Perdant",
                     marker=dict(color="#ec4647", cornerradius=4),
                     hovertemplate="Elo %{x}<br>Perdant : %{y:+.1f} points<extra></extra>"))
fig.update_layout(barmode="relative")
fig.update_yaxes(title="Points Elo (moyenne)", zeroline=True, zerolinecolor=GRID)
fig.update_xaxes(title="Elo moyen des deux joueurs")
show(base_layout(fig, 340, legend=True))
st.caption("Parties décisives uniquement. Les joueurs avec peu de parties ont un Elo provisoire "
           "qui varie beaucoup plus.")
