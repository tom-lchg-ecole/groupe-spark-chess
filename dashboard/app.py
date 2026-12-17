"""Dashboard des parties Lichess : lit dans HDFS les agrégats produits par build_dashboard.py."""
import json
import os
import random
from pathlib import Path

import chess
import chess.svg
import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st
from streamlit.components.v1 import declare_component

WEBHDFS = os.environ.get("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
DASHBOARD = "/chess/analytics/dashboard"

BLUE = "#257de0"          # couleur unique des séries
BLUE_LIGHT = "#9dc8f7"    # jour incomplet
FONT = dict(family="Inter, system-ui, sans-serif", size=13)

st.set_page_config(page_title="Parties Lichess", page_icon="♟", layout="wide",
                   initial_sidebar_state="expanded")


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


def general():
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
    games_per_day = kpis.get("games_per_day")
    c4.metric("Parties par jour", fr(games_per_day) if pd.notna(games_per_day) else "—",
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


OUTCOMES = [
    ("white_wins", "Victoires des blancs", BLUE),
    ("draws", "Nulles", "#a9b5c5"),
    ("black_wins", "Victoires des noirs", "#334155"),
]
COUNTS = ["games", *(key for key, _, _ in OUTCOMES)]


def load_exploration(name):
    try:
        rows = load(name)
    except (requests.RequestException, KeyError) as err:
        st.warning("Cette vue attend les données calculées par Spark.")
        st.caption(f"Détail : {err}")
        return pd.DataFrame()
    if rows.empty:
        st.info("Aucune partie disponible pour cette analyse.")
    return rows


def elo_label(low):
    return f"{low}–{low + 199}"


def results_chart(rows, labels, horizontal=False):
    fig = go.Figure()
    for key, name, color in OUTCOMES:
        share = rows[key] / rows["games"]
        axes = dict(x=share, y=labels) if horizontal else dict(x=labels, y=share)
        ratio = "%{x:.1%}" if horizontal else "%{y:.1%}"
        fig.add_bar(**axes, name=name, marker_color=color, orientation="h" if horizontal else "v",
                    customdata=list(zip(rows[key].map(fr), rows["games"].map(fr))),
                    hovertemplate=f"{name} · {ratio}<br>%{{customdata[0]}} sur "
                                  "%{customdata[1]} parties<extra></extra>")
    base_layout(fig, 90 + 34 * len(rows) if horizontal else 340)
    fig.update_layout(barmode="stack", showlegend=True,
                      legend=dict(orientation="h", x=0, y=1.02, yanchor="bottom"),
                      margin=dict(l=8, r=8, t=55, b=8))
    if horizontal:
        fig.update_xaxes(tickformat=".0%", range=[0, 1])
        fig.update_yaxes(type="category", autorange="reversed")
    else:
        fig.update_yaxes(tickformat=".0%", range=[0, 1])
        fig.update_xaxes(type="category")
    st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})


def results_table(rows, group, title):
    table = rows[[group, "games"]].rename(columns={group: title, "games": "Parties"})
    for key, name, _ in OUTCOMES:
        table[name] = (rows[key] / rows["games"]).map(pct)
    with st.expander("Voir les effectifs et les taux"):
        st.dataframe(table, hide_index=True, use_container_width=True)


def openings():
    st.title("Ouvertures")
    st.caption("Compare les familles d’ouvertures par tranche d’Elo moyen des deux joueurs.")
    rows = load_exploration("openings")
    if rows.empty:
        return

    level = st.selectbox("Tranche d’Elo", [None, *sorted(rows["elo"].unique())],
                         format_func=lambda value: "Tous niveaux" if value is None else elo_label(value))
    selected = rows if level is None else rows[rows["elo"] == level]
    top = (selected.groupby("opening", as_index=False)[COUNTS].sum()
           .sort_values(["games", "opening"], ascending=[False, True]).head(10))

    st.subheader("Les 10 familles les plus jouées")
    labels = [f"{r.opening} · {fr(r.games)}" for r in top.itertuples()]
    results_chart(top, labels, horizontal=True)
    results_table(top, "opening", "Famille d’ouverture")

    st.subheader("Explorer une famille")
    families = top["opening"].tolist()
    others = sorted(set(rows["opening"]) - set(families))
    family = st.selectbox("Famille d’ouverture", families + others)
    profile = rows[rows["opening"] == family].sort_values("elo").assign(
        level=lambda data: data["elo"].map(elo_label))
    st.caption(f"{fr(profile['games'].sum())} parties pour cette famille, tous niveaux confondus.")
    results_chart(profile, profile["level"])
    results_table(profile, "level", "Tranche d’Elo")


def ratings():
    st.title("Niveau Elo")
    st.caption("Les parties sont regroupées par tranches de 200 points selon l’Elo moyen des deux joueurs.")
    rows = load_exploration("ratings")
    if rows.empty:
        return

    speed = st.selectbox("Cadence", [None, *sorted(rows["speed"].unique())],
                         format_func=lambda value: "Toutes les cadences" if value is None else value)
    selected = rows if speed is None else rows[rows["speed"] == speed]
    by_elo = selected.groupby("elo", as_index=False)[COUNTS].sum().assign(
        level=lambda data: data["elo"].map(elo_label))

    st.subheader("Nombre de parties par tranche")
    st.caption(f"{fr(by_elo['games'].sum())} parties dans la sélection.")
    fig = go.Figure(go.Bar(x=by_elo["level"], y=by_elo["games"],
                           marker=dict(color=BLUE, cornerradius=4),
                           hovertemplate="%{x} Elo<br>%{y:,} parties<extra></extra>"))
    fig.update_yaxes(tickformat="~s")
    st.plotly_chart(base_layout(fig, 300), use_container_width=True,
                    config={"displayModeBar": False})

    st.subheader("Résultats par tranche")
    results_chart(by_elo, by_elo["level"])
    results_table(by_elo, "level", "Tranche d’Elo")


TRAINING_MIN_GAMES = 20
PIECE_SVGS = {symbol: chess.svg.piece(chess.Piece.from_symbol(symbol)) for symbol in "PNBRQKpnbrqk"}
chessboard = declare_component("chessboard", path=str(Path(__file__).with_name("board").resolve()))


def training_elo_label(elo):
    if elo == 0:
        return "Tous niveaux"
    if elo == 600:
        return "600 Elo (moins de 700)"
    if elo == 3000:
        return "3000 Elo (2900 et plus)"
    return f"{elo} Elo ({elo - 100}–{elo + 99})"


def training_elo_context(elo):
    if elo == 0:
        return "tous niveaux confondus"
    if elo == 600:
        return "sous 700 Elo"
    if elo == 3000:
        return "à partir de 2900 Elo"
    return f"autour de {elo} Elo"


def new_exercise(positions, elo):
    previous = st.session_state.get("training_exercise")
    seen = previous["seen"] if previous and previous.get("elo") == elo else set()
    available = [fen for fen in positions if fen not in seen]
    if not available:
        seen = set()
        available = [fen for fen in positions if fen != previous["fen"]] or positions
    fen = random.choice(available)
    st.session_state["training_exercise"] = {
        "fen": fen,
        "elo": elo,
        "seen": seen | {fen},
        "number": previous["number"] + 1 if previous else 1,
        "played": "",
    }


def training_table(rows, height=None):
    table = rows[["san", "frequency", "score", "games"]].rename(columns={
        "san": "Coup", "frequency": "Fréquence", "score": "Score", "games": "Parties",
    })
    table["Fréquence"] = table["Fréquence"].map(pct)
    table["Score"] = table["Score"].map(pct)
    st.dataframe(table, hide_index=True, use_container_width=True, height=height)


def explain_ranking(san, found, leader, total_games):
    reference = (f"**{leader.san}** arrive en tête avec un score de "
                 f"**{pct(leader.score)}** sur {fr(leader.games)} parties.")
    if found.empty:
        return (f"Sur les {fr(total_games)} parties où cette position est apparue, "
                f"personne n’a joué **{san}**. On manque de données pour évaluer ton coup. {reference}")

    result = found.iloc[0]
    if result.games < TRAINING_MIN_GAMES:
        games = "une seule partie" if result.games == 1 else f"{fr(result.games)} parties"
        return (f"Le score de **{san}** ({pct(result.score)}) repose sur {games}. "
                f"Il faut au moins {TRAINING_MIN_GAMES} parties pour entrer au classement. "
                f"{reference}")

    gap = (leader.score - result.score) * 100
    difference = ("moins de 0,1 point" if gap < 0.05 else
                  f"{fr(gap, 1)} point{'s' if round(gap, 1) >= 2 else ''}")
    return (f"{reference} Avec **{san}**, les joueurs ont marqué {pct(result.score)} "
            f"des points possibles sur {fr(result.games)} parties, soit **{difference} de moins**.")


def training():
    st.title("Entraînement")
    st.caption("Joue un coup dans une position d’ouverture, puis compare-le aux coups joués sur Lichess.")
    rows = load_exploration("training_elo")
    if rows.empty:
        return

    elo = st.selectbox("Niveau de comparaison", sorted(rows["elo"].unique()),
                       format_func=training_elo_label, key="training-elo")
    rows = rows[rows["elo"] == elo]
    positions = rows["fen"].drop_duplicates().tolist()
    exercise = st.session_state.get("training_exercise")
    if not exercise or exercise.get("elo") != elo or exercise["fen"] not in positions:
        new_exercise(positions, elo)
        exercise = st.session_state["training_exercise"]
    fen, played = exercise["fen"], exercise["played"]
    board = chess.Board(fen)
    # Préparer les positions pour afficher le coup sans attendre le retour de Streamlit.
    positions_after = {}
    for move in list(board.legal_moves):
        board.push(move)
        positions_after[move.uci()] = board.board_fen()
        board.pop()
    moves = rows[rows["fen"] == fen]
    total_games = moves["games"].sum()
    moves = moves.assign(
        score=lambda data: (data["wins"] + 0.5 * data["draws"]) / data["games"],
        frequency=lambda data: data["games"] / total_games)
    popular = moves[moves["games"] == moves["games"].max()].sort_values("san")
    ranked = moves[moves["games"] >= TRAINING_MIN_GAMES].sort_values(
        ["score", "games", "san"], ascending=[False, False, True])
    rare = moves[moves["games"] < TRAINING_MIN_GAMES].sort_values(
        ["games", "san"], ascending=[False, True])
    best = ranked.iloc[0]["uci"] if played and not ranked.empty else ""

    left, right = st.columns([1, 1], gap="large")
    with left:
        selected = chessboard(fen=fen, positionsAfter=positions_after, played=played, best=best,
                              popular=popular.iloc[0]["uci"] if played else "",
                              pieces=PIECE_SVGS, key=f"training-board-{exercise['number']}",
                              default=None)
        if not played and isinstance(selected, str) and selected in positions_after:
            exercise["played"] = selected
            st.rerun()

    with right:
        side = "blancs" if board.turn == chess.WHITE else "noirs"
        if not played:
            st.subheader(f"Aux {side} de jouer")
            st.write("Sélectionne une pièce, puis sa case de destination.")
        else:
            st.subheader(f"Résultats des {side}")
            san = board.san(chess.Move.from_uci(played))
            found = moves[moves["uci"] == played]
            st.markdown(f"**Ton coup · `{san}`**")
            if not found.empty:
                training_table(found)
            most_played = popular.iloc[0]
            popular_moves = ", ".join(popular["san"])
            popular_label = "Coup le plus joué" if len(popular) == 1 else "Coups les plus joués"
            popular_label += f" {training_elo_context(elo)}"
            if len(popular) > 1:
                popular_label += ", ex æquo"
            each = " chacun" if len(popular) > 1 else ""
            st.markdown(f"**{popular_label} · {popular_moves}**  \n"
                        f"{pct(most_played.frequency)}{each}, soit {fr(most_played.games)} "
                        f"sur {fr(total_games)} parties dans cette position.")
            if not ranked.empty:
                leaders = ranked.loc[ranked["score"] == ranked.iloc[0]["score"], "uci"]
                if played in leaders.values:
                    st.success("Ton coup atteint le meilleur score statistique.")
                else:
                    st.info(explain_ranking(san, found, ranked.iloc[0], total_games))
                st.markdown("**Meilleurs coups observés**")
                training_table(ranked, height=245 if len(ranked) > 6 else None)
            else:
                st.caption(f"Aucun coup n’atteint {TRAINING_MIN_GAMES} parties pour entrer au classement.")
            if not rare.empty:
                with st.expander(f"Coups joués moins de {TRAINING_MIN_GAMES} fois ({len(rare)})"):
                    training_table(rare)

        st.button("Position suivante", on_click=new_exercise, args=(positions, elo),
                  disabled=len(positions) < 2)
        with st.expander("Comment lire les scores ?"):
            st.write(
                "La fréquence est la part des parties où un coup a été joué dans cette position, "
                "parmi les joueurs du niveau sélectionné qui avaient le trait. "
                f"Un coup entre dans le classement à partir de {TRAINING_MIN_GAMES} parties. "
                "Un score de 60 % correspond à 60 points sur 100 parties. Une victoire vaut "
                "1 point, une nulle 0,5 et une défaite 0, du point de vue du joueur au trait."
            )
            st.caption(
                "Positions observées après 2 à 10 demi-coups dans un échantillon de 4 % "
                "des parties Lichess importées. Le niveau correspond à l’Elo du joueur au trait. "
                "Le classement est calculé sans moteur d’analyse."
            )


st.html("""
<style>
[data-testid="stSidebar"] a[href$="/entrainement"] {
    min-height: 3.25rem;
    gap: 0.875rem;
    padding: 0.75rem 1rem;
    margin-bottom: 0.75rem;
    border-radius: 0.75rem;
    background: #167849;
}
[data-testid="stSidebar"] a[href$="/entrainement"]:hover {
    background: #12653d;
}
[data-testid="stSidebar"] a[href$="/entrainement"] span {
    color: white;
    font-size: 1.125rem;
    font-weight: 650;
}
[data-testid="stSidebar"] a[href$="/entrainement"] span[data-testid="stIconMaterial"] {
    font-size: 1.5rem;
    font-weight: 400;
}
</style>
""")

st.navigation([
    st.Page(training, title="Entraînement", icon=":material/sports_esports:", url_path="entrainement"),
    st.Page(general, title="Général", icon=":material/dashboard:", default=True),
    st.Page(openings, title="Ouvertures", icon=":material/account_tree:", url_path="ouvertures"),
    st.Page(ratings, title="Niveau Elo", icon=":material/bar_chart:", url_path="niveau-elo"),
]).run()
