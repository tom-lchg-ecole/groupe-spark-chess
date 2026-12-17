"""Ouvertures : popularité et taux de victoire selon le niveau des joueurs."""
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from common import (BLUE, CATEGORICAL, DIVERGING, GRID, apply_filters, base_layout, fr, level_label,
                    load_or_stop, pct, show, sum_results)

(openings,) = load_or_stop(["openings"])

st.title("Analyse des ouvertures")
st.caption("Ouvertures regroupées par famille : « Sicilian Defense: Najdorf Variation » "
           "compte comme « Sicilian Defense ».")

# Filtres propres à la page.
c1, c2, c3 = st.columns(3)
balanced = c1.toggle("Seulement les parties équilibrées", value=True,
                     help="Écart d'Elo inférieur à 100 points entre les deux joueurs : "
                          "le résultat dépend alors surtout de l'ouverture, pas de l'écart "
                          "de niveau.")
top_n = c2.slider("Nombre d'ouvertures", 5, 25, 12)
min_games = c3.select_slider("Parties minimum par case", [100, 500, 1000, 5000, 10000],
                             value=1000, help="En dessous, le taux n'est pas assez fiable "
                                              "et la case reste vide.")

data = apply_filters(openings)
if balanced:
    data = data[data["balanced"]]
if data.empty:
    st.info("Aucune partie ne correspond aux filtres choisis.")
    st.stop()

by_opening = sum_results(data, "opening").sort_values("games", ascending=False)
by_opening["share"] = by_opening["games"] / by_opening["games"].sum()
top = by_opening.head(top_n)

# --------------------------------------------------------------------------
# 1. Les plus jouées
# --------------------------------------------------------------------------

st.subheader(f"Les {top_n} ouvertures les plus jouées")
fig = go.Figure(go.Bar(
    y=top["opening"], x=top["games"], orientation="h",
    marker=dict(color=BLUE, cornerradius=4),
    text=[pct(s) for s in top["share"]], textposition="outside", cliponaxis=False,
    customdata=list(zip(top["games"].map(fr), top["white_rate"].map(pct))),
    hovertemplate="<b>%{y}</b><br>%{customdata[0]} parties<br>"
                  "Blancs gagnent %{customdata[1]}<extra></extra>"))
fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
fig.update_xaxes(tickformat="~s", showgrid=True, gridcolor=GRID,
                 range=[0, top["games"].max() * 1.15])
show(base_layout(fig, 40 + 28 * len(top)))

# --------------------------------------------------------------------------
# 2. Heatmap : taux de victoire des blancs par ouverture et par niveau
# --------------------------------------------------------------------------

st.subheader("Taux de victoire des blancs selon l'ouverture et le niveau")
cells = sum_results(data[data["opening"].isin(top["opening"])], ["opening", "elo_bucket"])
cells.loc[cells["games"] < min_games, "white_rate"] = None   # échantillon trop petit
rates = (cells.pivot(index="opening", columns="elo_bucket", values="white_rate")
         .reindex(top["opening"]))
games = (cells.pivot(index="opening", columns="elo_bucket", values="games")
         .reindex(index=rates.index, columns=rates.columns).fillna(0))

fig = go.Figure(go.Heatmap(
    z=rates.values * 100, x=[level_label(b) for b in rates.columns], y=rates.index,
    customdata=games.values,
    colorscale=DIVERGING, zmid=50, zmin=40, zmax=60, xgap=2, ygap=2,
    text=[[("" if v != v else f"{v * 100:.0f}") for v in row] for row in rates.values],
    texttemplate="%{text}", colorbar=dict(title="% blancs", thickness=12),
    hovertemplate="<b>%{y}</b> · Elo %{x}<br>Blancs gagnent %{z:.1f} %<br>"
                  "%{customdata:,.0f} parties<extra></extra>"))
fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
fig.update_xaxes(title="Elo moyen des deux joueurs")
show(base_layout(fig, 80 + 30 * len(rates)))
st.caption("Bleu : les blancs gagnent plus souvent que les noirs. Orange : l'inverse. "
           f"Case vide : moins de {fr(min_games)} parties.")

# --------------------------------------------------------------------------
# 3. Classements : meilleur taux pour les blancs, pour les noirs, le plus de nulles
# --------------------------------------------------------------------------

st.subheader("Classement des ouvertures")
criteria = {"Victoires des blancs": "white_rate", "Victoires des noirs": "black_rate",
            "Parties nulles": "draw_rate"}
c1, c2 = st.columns([1, 2])
criterion = c1.radio("Classer par", list(criteria), horizontal=False)
c1.caption(f"Ouvertures avec au moins {fr(min_games * 10)} parties.")
column = criteria[criterion]
ranking = (by_opening[by_opening["games"] >= min_games * 10]
           .sort_values(column, ascending=False).head(10))
with c2:
    if ranking.empty:
        st.info("Pas assez de parties pour ce classement.")
    else:
        color = {"white_rate": "#257de0", "black_rate": "#f47230", "draw_rate": "#a3a3a3"}
        fig = go.Figure(go.Bar(
            y=ranking["opening"], x=ranking[column] * 100, orientation="h",
            marker=dict(color=color[column], cornerradius=4),
            text=[pct(v) for v in ranking[column]], textposition="outside", cliponaxis=False,
            customdata=ranking["games"],
            hovertemplate="<b>%{y}</b><br>%{x:.1f} %<br>%{customdata:,} parties<extra></extra>"))
        fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
        fig.update_xaxes(ticksuffix=" %", showgrid=True, gridcolor=GRID,
                         range=[0, ranking[column].max() * 100 * 1.2])
        show(base_layout(fig, 40 + 30 * len(ranking)))

# --------------------------------------------------------------------------
# 4. Popularité selon le niveau
# --------------------------------------------------------------------------

st.subheader("Popularité selon le niveau")
by_level = data.groupby(["opening", "elo_bucket"], as_index=False)["games"].sum()
by_level["share"] = by_level["games"] / by_level.groupby("elo_bucket")["games"].transform("sum")

chosen = st.multiselect("Ouvertures à comparer", by_opening["opening"],
                        default=list(top["opening"].head(5)))
lines = by_level[by_level["opening"].isin(chosen)].sort_values("elo_bucket")
lines["niveau"] = lines["elo_bucket"].map(level_label)
fig = px.line(lines, x="niveau", y="share", color="opening", markers=True,
              category_orders={"niveau": [level_label(b) for b in sorted(by_level["elo_bucket"].unique())]},
              color_discrete_sequence=CATEGORICAL, custom_data=["opening", "games"])
fig.update_traces(line_width=2, marker_size=8,
                  hovertemplate="<b>%{customdata[0]}</b> · Elo %{x}<br>"
                                "%{y:.1%} des parties<br>%{customdata[1]:,} parties<extra></extra>")
fig.update_yaxes(tickformat=".0%", title="Part des parties du niveau")
fig.update_xaxes(title="Elo moyen des deux joueurs")
show(base_layout(fig, 380, legend=True))

# Favorites des débutants et des experts
left, right = st.columns(2)
for place, title, levels in [(left, "Favorites des débutants (< 1200)", (600, 1000)),
                              (right, "Favorites des experts (2000+)", (2000, 2400))]:
    group = by_level[by_level["elo_bucket"].between(*levels)]
    favorites = group.groupby("opening", as_index=False)["games"].sum()
    favorites["share"] = favorites["games"] / favorites["games"].sum()
    favorites = favorites.sort_values("games", ascending=False).head(8)
    with place:
        st.markdown(f"**{title}**")
        if favorites.empty:
            st.info("Niveau exclu par les filtres.")
            continue
        fig = go.Figure(go.Bar(
            y=favorites["opening"], x=favorites["share"] * 100, orientation="h",
            marker=dict(color=BLUE, cornerradius=4),
            text=[pct(s) for s in favorites["share"]], textposition="outside",
            cliponaxis=False,
            hovertemplate="<b>%{y}</b><br>%{x:.1f} % des parties<extra></extra>"))
        fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
        fig.update_xaxes(ticksuffix=" %", showgrid=True, gridcolor=GRID,
                         range=[0, favorites["share"].max() * 100 * 1.25])
        show(base_layout(fig, 40 + 30 * len(favorites)))

with st.expander("Voir le tableau des ouvertures"):
    table = by_opening.assign(
        **{"% blancs": (by_opening["white_rate"] * 100).round(1),
           "% nulles": (by_opening["draw_rate"] * 100).round(1),
           "% noirs": (by_opening["black_rate"] * 100).round(1)})
    st.dataframe(table[["opening", "games", "% blancs", "% nulles", "% noirs"]]
                 .rename(columns={"opening": "Ouverture", "games": "Parties"}),
                 hide_index=True, width="stretch")
