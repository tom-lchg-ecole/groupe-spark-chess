"""Live & prédictions : partie Lichess TV en direct, lue dans Kafka.

Chaîne de traitement : tv-producer -> Kafka "lichess-tv" -> live_explorer.py (Spark Streaming)
-> Kafka "lichess-predictions". Chaque message contient la position, les pendules et les
coups les plus joués historiquement dans cette position (top_moves).
"""
import chess
import chess.svg
import pandas as pd
import streamlit as st

from common import fr, pct, read_last_messages

BUFFER = 800          # messages relus à chaque rafraîchissement
REFRESH_SECONDS = 3
ARROW_COLORS = ["#257de0cc", "#257de088", "#257de055"]   # 1er, 2e, 3e coup probable
SOURCES = {"level": "parties du même niveau", "all_levels": "tous niveaux confondus",
           "unknown": "position inconnue de la base"}

st.title("Live & prédictions")
st.caption("Partie diffusée sur Lichess TV, coup par coup. Les flèches montrent les coups "
           "les plus joués dans cette position par les joueurs du dataset.")


def clock(seconds):
    if seconds is None or seconds != seconds:
        return "-"
    seconds = int(seconds)
    return f"{seconds // 60}:{seconds % 60:02d}"


def game_events(messages, game_id):
    """Messages d'une partie, un par demi-coup, dans l'ordre."""
    events = {m["ply"]: m for m in messages if m.get("game_id") == game_id}
    return [events[p] for p in sorted(events)]


def move_list(events):
    """Liste des coups en notation algébrique (« 1. e4 e5 2. Cf3 »)."""
    if not events or events[0]["ply"] != 0:
        # Le début de la partie n'est plus dans les messages relus : coups en notation UCI.
        return " ".join(e["last_move"] for e in events if e.get("last_move"))
    board, text = chess.Board(), []
    for event in events[1:]:
        try:
            move = board.parse_uci(event["last_move"])   # vérifie que le coup est légal
            san = board.san(move)
            board.push(move)
        except (ValueError, TypeError):
            break
        if board.turn == chess.BLACK:   # les blancs viennent de jouer
            text.append(f"{board.fullmove_number}.")
        text.append(san)
    return " ".join(text)


def prediction_score(events):
    """Compare le coup joué aux coups prédits pour la position précédente."""
    hits = {1: 0, 3: 0, 5: 0}
    total = 0
    for before, after in zip(events, events[1:]):
        predicted = [m["move_uci"] for m in (before.get("top_moves") or [])]
        if not predicted or after["ply"] != before["ply"] + 1:
            continue
        total += 1
        for n in hits:
            hits[n] += after.get("last_move") in predicted[:n]
    return total, hits


def board_svg(event):
    board = chess.Board(event["fen"])
    last = chess.Move.from_uci(event["last_move"]) if event.get("last_move") else None
    arrows = []
    for move, color in zip(event.get("top_moves") or [], ARROW_COLORS):
        m = chess.Move.from_uci(move["move_uci"])
        arrows.append(chess.svg.Arrow(m.from_square, m.to_square, color=color))
    return chess.svg.board(board, lastmove=last, arrows=arrows, size=420,
                           colors={"square light": "#eeeed2", "square dark": "#769656"})


def kafka_down(err):
    st.info("Kafka n'est pas joignable. Démarrez le flux temps réel :\n\n"
            "`docker compose --profile realtime up -d`\n\n"
            "puis le job de streaming :\n\n"
            "`docker compose exec spark-master spark-submit --packages "
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 "
            "/home/jovyan/work/jobs/live_explorer.py`")
    st.caption(f"Détail : {err}")


@st.fragment(run_every=REFRESH_SECONDS)
def live():
    """Relu toutes les REFRESH_SECONDS secondes, sans recharger le reste de la page."""
    try:
        messages = read_last_messages("lichess-predictions", BUFFER)
        with_predictions = bool(messages)
        if not messages:
            messages = read_last_messages("lichess-tv", BUFFER)
    except Exception as err:   # Kafka arrêté pendant la démo
        kafka_down(err)
        return
    if not messages:
        st.info("Kafka est démarré mais aucun coup n'a encore été reçu. "
                "Vérifiez les logs : `docker compose logs -f tv-producer`")
        return
    if not with_predictions:
        st.warning("Les coups de Lichess TV arrivent, mais **aucune prédiction** n'a été publiée "
                   "dans Kafka : le job `live_explorer.py` ne tourne pas ou s'est arrêté. "
                   "Il a besoin de la table `/chess/analytics/explorer_top`, calculée par "
                   "`build_explorer.py` (environ 16 minutes) :\n\n"
                   "`docker compose exec spark-master spark-submit "
                   "/home/jovyan/work/jobs/build_explorer.py --fraction 0.05 --full-from 2200`\n\n"
                   "puis relancez `live_explorer.py` (commande dans le README) et laissez-le tourner.")

    messages.sort(key=lambda m: m.get("received_at") or 0)
    current_id = messages[-1]["game_id"]
    events = game_events(messages, current_id)
    now = events[-1]

    board_col, info_col = st.columns([5, 6])
    with board_col:
        st.markdown(board_svg(now), unsafe_allow_html=True)
        st.caption(f"Partie [{current_id}](https://lichess.org/{current_id}) · "
                   f"demi-coup {now['ply']}")

    with info_col:
        # Les noirs en haut, comme sur l'échiquier.
        c1, c2 = st.columns([3, 1])
        c1.markdown(f"⚫ **{now['black_name']}** ({now.get('black_rating') or '?'})")
        c2.metric("Pendule noirs", clock(now.get("black_clock")), label_visibility="collapsed")
        c1, c2 = st.columns([3, 1])
        c1.markdown(f"⚪ **{now['white_name']}** ({now.get('white_rating') or '?'})")
        c2.metric("Pendule blancs", clock(now.get("white_clock")), label_visibility="collapsed")

        side = "blancs" if chess.Board(now["fen"]).turn == chess.WHITE else "noirs"
        st.markdown(f"**Coups les plus probables pour les {side}**")
        top = now.get("top_moves") or []
        if top:
            table = pd.DataFrame(top)
            table = pd.DataFrame({
                "Coup": table["move_san"],
                "Joué dans": table["share"].map(pct),
                "Blancs": table["white_rate"].map(lambda x: pct(x, 0)),
                "Nulles": table["draw_rate"].map(lambda x: pct(x, 0)),
                "Noirs": table["black_rate"].map(lambda x: pct(x, 0)),
                "Parties": table["games"].map(fr),
            })
            st.dataframe(table, hide_index=True, width="stretch")
            st.caption(f"D'après {fr(now.get('position_games') or 0)} parties, "
                       f"{SOURCES.get(now.get('source'), '')}.")
        elif with_predictions:
            known = [e["ply"] for e in events if e.get("top_moves")]
            last = f" Dernière position connue : demi-coup {known[-1]}." if known else ""
            st.info("Position absente de la base : la table de l'explorer ne couvre que les "
                    f"24 premiers demi-coups des parties du dataset.{last}")
        st.caption(f"Positions trouvées dans la base pour cette partie : "
                   f"{sum(1 for e in events if e.get('top_moves'))} sur {len(events)}.")

        total, hits = prediction_score(events)
        if total:
            st.markdown("**Réussite des prédictions sur cette partie**")
            c1, c2, c3 = st.columns(3)
            c1.metric("1er choix", pct(hits[1] / total, 0), help=f"Sur {total} coups prédits.")
            c2.metric("Dans le top 3", pct(hits[3] / total, 0))
            c3.metric("Dans le top 5", pct(hits[5] / total, 0))

    st.markdown("**Coups joués**")
    st.text(move_list(events) or "La partie commence.")

    # Les autres parties encore présentes dans les messages relus.
    games = []
    for game_id in dict.fromkeys(m["game_id"] for m in reversed(messages)):
        evs = game_events(messages, game_id)
        total, hits = prediction_score(evs)
        games.append({"Partie": game_id,
                      "Blancs": f"{evs[-1]['white_name']} ({evs[-1].get('white_rating')})",
                      "Noirs": f"{evs[-1]['black_name']} ({evs[-1].get('black_rating')})",
                      "Demi-coups": evs[-1]["ply"],
                      "Coups prédits": total,
                      "1er choix": pct(hits[1] / total, 0) if total else "-",
                      "Top 3": pct(hits[3] / total, 0) if total else "-"})
    with st.expander(f"Parties récentes ({len(games)})"):
        st.dataframe(pd.DataFrame(games), hide_index=True, width="stretch")


# On vérifie une fois que Kafka répond avant de lancer le rafraîchissement automatique.
try:
    read_last_messages("lichess-tv", 1)
except Exception as err:
    kafka_down(err)
    st.stop()
live()
