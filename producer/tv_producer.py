"""Suit les parties de Lichess TV depuis leur premier coup et les publie dans Kafka.

1. /api/tv/channels donne la partie diffusée sur la chaîne choisie.
2. /api/stream/game/{id} renvoie toute la partie depuis la position initiale, puis
   chaque nouveau coup, et se ferme à la fin de la partie.
3. On revient à l'étape 1 pour la partie suivante.

Un seul flux est ouvert à la fois, comme Lichess le demande. Chaque message Kafka est
autonome : partie, joueurs, position (FEN), dernier coup, numéro du demi-coup, pendules.
"""
import json
import os
import signal
import sys
import time
from collections import deque

import requests
from confluent_kafka import Producer

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "lichess-tv")
# best, blitz, bullet, rapid, classical, ultraBullet...
CHANNEL = os.environ.get("TV_CHANNEL", "").strip() or "best"
API = "https://lichess.org/api"
HEADERS = {"Accept": "application/x-ndjson", "User-Agent": "spark-chess-tv-producer"}

running = True


def stop(*_):
    global running
    running = False


class RateLimited(Exception):
    pass


def get(url, **kwargs):
    resp = requests.get(url, headers=HEADERS, timeout=(10, 60), **kwargs)
    if resp.status_code == 429:
        resp.close()
        raise RateLimited()
    resp.raise_for_status()
    return resp


def current_game():
    channels = get(f"{API}/tv/channels").json()
    if CHANNEL not in channels:
        raise ValueError(f"Chaîne inconnue {CHANNEL!r}, choix : {', '.join(channels)}")
    return channels[CHANNEL]["gameId"]


def players(info):
    out = {}
    for color in ("white", "black"):
        p = info.get("players", {}).get(color, {})
        out[f"{color}_name"] = (p.get("user") or {}).get("name", "anonyme")
        out[f"{color}_rating"] = p.get("rating")
    return out


def follow(producer, game_id):
    """Publie la partie depuis le premier coup ; renvoie le statut final."""
    with get(f"{API}/stream/game/{game_id}", stream=True) as resp:
        game, ply = None, 0
        for line in resp.iter_lines():
            if not running:
                return None
            if not line:
                continue  # keep-alive
            msg = json.loads(line)
            if "id" in msg:  # ligne d'information : début ou fin de partie
                if game is None:
                    if msg.get("variant", {}).get("key") != "standard":
                        return "variante ignorée"
                    game = {"game_id": game_id, "channel": CHANNEL, **players(msg)}
                    print(f"Partie {game_id} : {game['white_name']} ({game['white_rating']}) - "
                          f"{game['black_name']} ({game['black_rating']})", flush=True)
                status = msg.get("status", {}).get("name")
                if status and status not in ("created", "started"):
                    return status
                continue
            if game is None or "fen" not in msg:
                continue
            event = {**game, "event": "start" if ply == 0 else "move", "ply": ply,
                     "fen": msg["fen"], "last_move": msg.get("lm"),
                     "white_clock": msg.get("wc"), "black_clock": msg.get("bc"),
                     "received_at": int(time.time() * 1000)}
            producer.produce(TOPIC, key=game_id, value=json.dumps(event))
            producer.poll(0)
            ply += 1
    return "flux fermé"


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    producer = Producer({"bootstrap.servers": KAFKA, "client.id": "lichess-tv"})
    print(f"Chaîne Lichess TV {CHANNEL!r} -> {KAFKA}/{TOPIC}", flush=True)
    done = deque(maxlen=50)  # parties terminées, pour ne pas les rejouer
    delay = 5
    while running:
        try:
            game_id = current_game()
            if game_id in done:
                time.sleep(3)  # la chaîne n'a pas encore changé de partie
                continue
            status = follow(producer, game_id)
            done.append(game_id)
            print(f"Partie {game_id} terminée ({status}).", flush=True)
            delay = 5
        except RateLimited:
            print("Lichess limite les requêtes (429), pause d'une minute.", flush=True)
            time.sleep(60)
        except (requests.RequestException, ValueError, KeyError) as err:
            print(f"Erreur ({err}), nouvelle tentative dans {delay} s.",
                  file=sys.stderr, flush=True)
            time.sleep(delay)
            delay = min(delay * 2, 120)
        finally:
            producer.flush(10)


if __name__ == "__main__":
    main()
