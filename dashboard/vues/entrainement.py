"""Entraînement : jouer un coup dans une position d'ouverture réelle et le comparer aux coups
joués sur Lichess par les joueurs du même niveau. Données : job build_training.py.
"""
import random

import chess
import chess.svg
import pandas as pd
import requests
import streamlit as st

from common import chessboard, fr, load, pct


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


TRAINING_MIN_GAMES = 20
PIECE_SVGS = {symbol: chess.svg.piece(chess.Piece.from_symbol(symbol)) for symbol in "PNBRQKpnbrqk"}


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
    # Streamlit 1.68 refuse height=None : "auto" laisse le tableau prendre sa hauteur naturelle.
    st.dataframe(table, hide_index=True, width="stretch", height=height or "auto")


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


training()
