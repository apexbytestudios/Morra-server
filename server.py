import os
import json
import uuid
import random
import string
import asyncio
from datetime import datetime
import websockets

PORT = int(os.environ.get("PORT", 10000))
FRIENDS_FILE = "morra_friends.json"

ROOMS = {}
LEADERBOARD = []  # Salva le ultime 50 partite giocate

# Mappa delle connessioni attive:
# ONLINE_BY_ID[player_id] = {"ws": websocket, "name": nickname, "code": friend_code, "status": "online" | "in_game"}
ONLINE_BY_ID = {}
WS_TO_PLAYER = {}  # websocket -> player_id
PENDING_CHALLENGES = {}  # challenge_id -> dict


def carica_friends_db():
    if os.path.exists(FRIENDS_FILE):
        try:
            with open(FRIENDS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    data.setdefault("players", {})      # player_id -> {"player_id", "nickname", "friend_code"}
                    data.setdefault("code_to_id", {})   # friend_code -> player_id
                    data.setdefault("friendships", {})  # player_id -> list[friend_id]
                    data.setdefault("pending", {})      # target_player_id -> list[requester_dict]
                    return data
        except Exception:
            pass
    return {
        "players": {},
        "code_to_id": {},
        "friendships": {},
        "pending": {},
    }


def salva_friends_db(db):
    try:
        with open(FRIENDS_FILE, "w", encoding="utf-8") as f:
            json.dump(db, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"Errore salvataggio amici: {e}", flush=True)


FRIENDS_DB = carica_friends_db()


def genera_friend_code(nickname: str) -> str:
    prefix = "".join(ch for ch in (nickname or "MORRA").upper() if ch.isalnum())[:6] or "MORRA"
    while True:
        suffix = "".join(random.choices(string.digits, k=4))
        code = f"{prefix}-{suffix}"
        if code not in FRIENDS_DB["code_to_id"]:
            return code


def registra_o_aggiorna_giocatore(nickname: str, player_id: str | None = None, friend_code: str | None = None):
    clean_name = (nickname or "Giocatore").strip() or "Giocatore"

    # Se arriva un friend_code esistente, prova a riagganciare quel profilo
    if friend_code:
        norm_code = friend_code.strip().upper()
        if norm_code in FRIENDS_DB["code_to_id"]:
            pid = FRIENDS_DB["code_to_id"][norm_code]
            rec = FRIENDS_DB["players"][pid]
            rec["nickname"] = clean_name
            FRIENDS_DB["friendships"].setdefault(pid, [])
            FRIENDS_DB["pending"].setdefault(pid, [])
            salva_friends_db(FRIENDS_DB)
            return rec

    if player_id and player_id in FRIENDS_DB["players"]:
        rec = FRIENDS_DB["players"][player_id]
        rec["nickname"] = clean_name
        FRIENDS_DB["friendships"].setdefault(player_id, [])
        FRIENDS_DB["pending"].setdefault(player_id, [])
        salva_friends_db(FRIENDS_DB)
        return rec

    new_id = player_id or f"p_{uuid.uuid4().hex[:10]}"
    new_code = genera_friend_code(clean_name)
    rec = {
        "player_id": new_id,
        "nickname": clean_name,
        "friend_code": new_code,
    }
    FRIENDS_DB["players"][new_id] = rec
    FRIENDS_DB["code_to_id"][new_code] = new_id
    FRIENDS_DB["friendships"].setdefault(new_id, [])
    FRIENDS_DB["pending"].setdefault(new_id, [])
    salva_friends_db(FRIENDS_DB)
    return rec


def get_player_status(player_id: str) -> str:
    info = ONLINE_BY_ID.get(player_id)
    if not info:
        return "offline"
    return info.get("status", "online")


def build_friends_state_payload(player_id: str) -> dict:
    friend_ids = FRIENDS_DB["friendships"].get(player_id, [])
    friends_list = []
    for fid in friend_ids:
        f_rec = FRIENDS_DB["players"].get(fid)
        if f_rec:
            online_info = ONLINE_BY_ID.get(fid)
            friends_list.append({
                "player_id": fid,
                "nickname": online_info["name"] if online_info else f_rec["nickname"],
                "friend_code": f_rec["friend_code"],
                "status": get_player_status(fid),
            })

    pending_list = []
    for req in FRIENDS_DB["pending"].get(player_id, []):
        req_id = req.get("player_id", "")
        r_rec = FRIENDS_DB["players"].get(req_id, {})
        pending_list.append({
            "player_id": req_id,
            "nickname": req.get("nickname") or r_rec.get("nickname", "Giocatore"),
            "friend_code": req.get("friend_code") or r_rec.get("friend_code", ""),
            "status": get_player_status(req_id),
        })

    my_rec = FRIENDS_DB["players"].get(player_id, {})
    return {
        "type": "friends_state",
        "player_id": player_id,
        "friend_code": my_rec.get("friend_code", ""),
        "friends": friends_list,
        "pending_requests": pending_list,
    }


async def send_json_safe(ws, payload: dict):
    try:
        await ws.send(json.dumps(payload))
    except Exception:
        pass


async def push_friends_state(player_id: str):
    info = ONLINE_BY_ID.get(player_id)
    if info and info.get("ws"):
        await send_json_safe(info["ws"], build_friends_state_payload(player_id))


async def broadcast_presence(player_id: str, status: str):
    if player_id in ONLINE_BY_ID:
        ONLINE_BY_ID[player_id]["status"] = status
    for fid in FRIENDS_DB["friendships"].get(player_id, []):
        f_info = ONLINE_BY_ID.get(fid)
        if f_info and f_info.get("ws"):
            await send_json_safe(f_info["ws"], {
                "type": "friend_status",
                "player_id": player_id,
                "status": status,
            })


def registra_partita_finita(room_code, vincitore, perdente, score_vincitore, score_perdente):
    voce = {
        "data": datetime.now().strftime("%d/%m/%Y %H:%M"),
        "vincitore": vincitore,
        "perdente": perdente,
        "punteggio": f"{score_vincitore}-{score_perdente}",
        "stanza": room_code
    }
    LEADERBOARD.insert(0, voce)
    if len(LEADERBOARD) > 50:
        LEADERBOARD.pop()


async def handle_client(websocket):
    room_code = None
    player_name = None
    player_id = None

    try:
        async for message in websocket:
            data = json.loads(message)
            msg_type = data.get("type")
            print("WS server received:", msg_type, data, flush=True)

            # Identificazione / inizializzazione stato amici
            if msg_type in ("friends_init", "get_friends", "identify", "hello"):
                rec = registra_o_aggiorna_giocatore(
                    nickname=data.get("player_name") or data.get("nickname") or "Giocatore",
                    player_id=data.get("player_id"),
                    friend_code=data.get("friend_code"),
                )
                player_id = rec["player_id"]
                player_name = rec["nickname"]
                WS_TO_PLAYER[websocket] = player_id
                ONLINE_BY_ID[player_id] = {
                    "ws": websocket,
                    "name": player_name,
                    "code": rec["friend_code"],
                    "status": "in_game" if room_code else "online",
                }
                await send_json_safe(websocket, build_friends_state_payload(player_id))
                await broadcast_presence(player_id, ONLINE_BY_ID[player_id]["status"])
                continue

            # Richiesta della Leaderboard direttamente via WebSocket
            if msg_type == "get_leaderboard":
                await send_json_safe(websocket, {
                    "type": "leaderboard_data",
                    "data": LEADERBOARD
                })
                continue

            # Richiesta dell'elenco delle stanze in attesa
            elif msg_type == "get_rooms":
                waiting_rooms = []
                for r_code, r in ROOMS.items():
                    if len(r["players"]) == 1:
                        host_name = r["players"][0][1]
                        waiting_rooms.append({
                            "room_code": r_code,
                            "host": host_name,
                            "punti_vittoria": r.get("punti", 5),
                            "has_password": bool(r.get("pass"))
                        })
                await send_json_safe(websocket, {
                    "type": "rooms_list",
                    "rooms": waiting_rooms
                })
                continue

            # Invia richiesta di amicizia tramite friend_code
            elif msg_type == "friend_request":
                if not player_id:
                    rec = registra_o_aggiorna_giocatore(data.get("player_name") or "Giocatore")
                    player_id = rec["player_id"]
                    player_name = rec["nickname"]
                    WS_TO_PLAYER[websocket] = player_id
                    ONLINE_BY_ID[player_id] = {
                        "ws": websocket,
                        "name": player_name,
                        "code": rec["friend_code"],
                        "status": "online",
                    }

                target_code = (data.get("friend_code") or "").strip().upper()
                target_id = FRIENDS_DB["code_to_id"].get(target_code)
                if not target_id or target_id not in FRIENDS_DB["players"]:
                    await send_json_safe(websocket, {
                        "type": "friend_error",
                        "msg": f"Codice amico '{target_code}' non trovato."
                    })
                    continue

                if target_id == player_id:
                    await send_json_safe(websocket, {
                        "type": "friend_error",
                        "msg": "Non puoi aggiungere te stesso."
                    })
                    continue

                if target_id in FRIENDS_DB["friendships"].get(player_id, []):
                    await send_json_safe(websocket, {
                        "type": "friend_notice",
                        "msg": "Siete gia' amici!"
                    })
                    continue

                my_rec = FRIENDS_DB["players"][player_id]
                pending_for_target = FRIENDS_DB["pending"].setdefault(target_id, [])
                if not any(item.get("player_id") == player_id for item in pending_for_target):
                    pending_for_target.append({
                        "player_id": player_id,
                        "nickname": my_rec["nickname"],
                        "friend_code": my_rec["friend_code"],
                    })
                    salva_friends_db(FRIENDS_DB)

                await send_json_safe(websocket, {
                    "type": "friend_request_sent",
                    "friend_code": target_code,
                    "msg": f"Richiesta inviata a {target_code}."
                })
                await push_friends_state(target_id)
                continue

            # Accetta o rifiuta una richiesta di amicizia
            elif msg_type == "friend_response":
                if not player_id:
                    continue
                requester_id = data.get("player_id", "")
                accept = bool(data.get("accept", False))

                pending_list = FRIENDS_DB["pending"].get(player_id, [])
                FRIENDS_DB["pending"][player_id] = [
                    item for item in pending_list if item.get("player_id") != requester_id
                ]

                if accept and requester_id in FRIENDS_DB["players"]:
                    my_friends = FRIENDS_DB["friendships"].setdefault(player_id, [])
                    req_friends = FRIENDS_DB["friendships"].setdefault(requester_id, [])
                    if requester_id not in my_friends:
                        my_friends.append(requester_id)
                    if player_id not in req_friends:
                        req_friends.append(player_id)

                salva_friends_db(FRIENDS_DB)
                await push_friends_state(player_id)
                if accept and requester_id:
                    await push_friends_state(requester_id)
                continue

            # Sfida un amico online (crea subito una stanza privata e avvisa entrambi)
            elif msg_type == "match_challenge":
                if not player_id:
                    continue
                to_id = data.get("to_player_id", "")
                target_info = ONLINE_BY_ID.get(to_id)
                if not target_info or not target_info.get("ws"):
                    await send_json_safe(websocket, {
                        "type": "friend_error",
                        "msg": "Il giocatore non e' online al momento."
                    })
                    continue

                challenge_id = f"ch_{uuid.uuid4().hex[:8]}"
                room_id = f"SFIDA-{uuid.uuid4().hex[:5].upper()}"
                room_pw = uuid.uuid4().hex[:6]
                punti_sfida = int(data.get("punti_vittoria", 5) or 5)

                PENDING_CHALLENGES[challenge_id] = {
                    "from_id": player_id,
                    "to_id": to_id,
                    "room_code": room_id,
                    "room_pass": room_pw,
                    "punti_vittoria": punti_sfida,
                }

                my_name = ONLINE_BY_ID[player_id]["name"]
                await send_json_safe(target_info["ws"], {
                    "type": "challenge_received",
                    "challenge_id": challenge_id,
                    "from_player_id": player_id,
                    "from_name": my_name,
                    "room_code": room_id,
                    "room_pass": room_pw,
                    "punti_vittoria": punti_sfida,
                })
                await send_json_safe(websocket, {
                    "type": "challenge_sent",
                    "challenge_id": challenge_id,
                    "to_player_id": to_id,
                    "room_code": room_id,
                    "room_pass": room_pw,
                    "punti_vittoria": punti_sfida,
                })
                continue

            elif msg_type == "challenge_response":
                challenge_id = data.get("challenge_id", "")
                accept = bool(data.get("accept", False))
                ch = PENDING_CHALLENGES.pop(challenge_id, None)
                if not ch:
                    continue
                from_info = ONLINE_BY_ID.get(ch["from_id"])
                if accept:
                    ready_payload = {
                        "type": "challenge_accepted",
                        "challenge_id": challenge_id,
                        "room_code": ch["room_code"],
                        "room_pass": ch["room_pass"],
                        "punti_vittoria": ch["punti_vittoria"],
                    }
                    await send_json_safe(websocket, ready_payload)
                    if from_info and from_info.get("ws"):
                        await send_json_safe(from_info["ws"], ready_payload)
                else:
                    if from_info and from_info.get("ws"):
                        await send_json_safe(from_info["ws"], {
                            "type": "challenge_declined",
                            "challenge_id": challenge_id,
                            "by_player_id": player_id or "",
                        })
                continue

            elif msg_type == "join":
                room_code = data.get("room_code")
                room_pass = data.get("room_pass")
                player_name = data.get("player_name", "Giocatore")
                punti = data.get("punti_vittoria", 5)

                if not room_code or not room_pass:
                    await send_json_safe(websocket, {"type": "error", "msg": "Nome stanza e password richiesti."})
                    await websocket.close()
                    return

                if not player_id:
                    rec = registra_o_aggiorna_giocatore(
                        nickname=player_name,
                        player_id=data.get("player_id"),
                        friend_code=data.get("friend_code"),
                    )
                    player_id = rec["player_id"]
                    WS_TO_PLAYER[websocket] = player_id
                    ONLINE_BY_ID[player_id] = {
                        "ws": websocket,
                        "name": player_name,
                        "code": rec["friend_code"],
                        "status": "in_game",
                    }
                    await broadcast_presence(player_id, "in_game")
                elif player_id in ONLINE_BY_ID:
                    ONLINE_BY_ID[player_id]["name"] = player_name
                    await broadcast_presence(player_id, "in_game")

                if room_code not in ROOMS:
                    ROOMS[room_code] = {
                        "pass": room_pass,
                        "players": [(websocket, player_name)],
                        "punti": punti,
                        "moves": {},
                        "scores": {player_name: 0},
                        "finished": False,
                        "restart_requests": set()
                    }
                else:
                    r = ROOMS[room_code]
                    if r["pass"] != room_pass:
                        await send_json_safe(websocket, {"type": "error", "msg": "Password stanza errata!"})
                        await websocket.close()
                        return

                    if len(r["players"]) >= 2:
                        await send_json_safe(websocket, {"type": "error", "msg": "La stanza e' gia' piena!"})
                        await websocket.close()
                        return

                    r["players"].append((websocket, player_name))
                    r["scores"][player_name] = 0

                    p1_ws, p1_name = r["players"][0]
                    p2_ws, p2_name = r["players"][1]

                    await send_json_safe(p1_ws, {"type": "init", "opponent_name": p2_name, "punti_vittoria": r["punti"]})
                    await send_json_safe(p2_ws, {"type": "init", "opponent_name": p1_name, "punti_vittoria": r["punti"]})

            elif msg_type == "move":
                r = ROOMS.get(room_code)
                if r and not r["finished"]:
                    r["moves"][player_name] = {"dita": data["dita"], "somma": data["somma"]}
                    if len(r["moves"]) == 2:
                        names = list(r["moves"].keys())
                        m1, m2 = r["moves"][names[0]], r["moves"][names[1]]
                        totale = m1["dita"] + m2["dita"]

                        win1, win2 = (m1["somma"] == totale), (m2["somma"] == totale)
                        if win1 and not win2:
                            r["scores"][names[0]] += 1
                            txt = f"Punto a {names[0]}!"
                        elif win2 and not win1:
                            r["scores"][names[1]] += 1
                            txt = f"Punto a {names[1]}!"
                        elif win1 and win2:
                            txt = "Entrambi avete indovinato! Nessun punto."
                        else:
                            txt = "Nessuno ha indovinato!"

                        res = {
                            "type": "round_result",
                            "moves": r["moves"],
                            "totale": totale,
                            "scores": r["scores"],
                            "esito_testo": txt
                        }

                        for p_ws, _ in r["players"]:
                            await send_json_safe(p_ws, res)

                        r["moves"] = {}

                        punti_target = r["punti"]
                        p1_name, p2_name = names[0], names[1]
                        s1, s2 = r["scores"][p1_name], r["scores"][p2_name]

                        if s1 >= punti_target or s2 >= punti_target:
                            r["finished"] = True
                            if s1 >= punti_target:
                                registra_partita_finita(room_code, p1_name, p2_name, s1, s2)
                            else:
                                registra_partita_finita(room_code, p2_name, p1_name, s2, s1)

            # --- GESTIONE RIVINCIATA / NUOVA PARTITA ---
            elif msg_type == "restart_request":
                r = ROOMS.get(room_code)
                if r and r["finished"]:
                    r.setdefault("restart_requests", set()).add(player_name)

                    payload_req = {
                        "type": "restart_requested_by",
                        "player_name": player_name
                    }
                    for p_ws, p_n in r["players"]:
                        if p_n != player_name:
                            await send_json_safe(p_ws, payload_req)

                    if len(r["restart_requests"]) >= 2:
                        r["finished"] = False
                        r["moves"] = {}
                        r["restart_requests"].clear()
                        for p_n in r["scores"]:
                            r["scores"][p_n] = 0

                        payload_start = {
                            "type": "restart_game",
                            "scores": r["scores"]
                        }
                        for p_ws, _ in r["players"]:
                            await send_json_safe(p_ws, payload_start)

            elif msg_type == "chat":
                r = ROOMS.get(room_code)
                if r:
                    testo = data.get("msg", "")
                    if testo:
                        payload = {
                            "type": "chat_msg",
                            "sender": player_name,
                            "msg": testo
                        }
                        for p_ws, _ in r["players"]:
                            await send_json_safe(p_ws, payload)

            # Gestione esplicita del messaggio di abbandono dal client
            elif msg_type == "leave":
                room_code = None
                if player_id and player_id in ONLINE_BY_ID:
                    ONLINE_BY_ID[player_id]["status"] = "online"
                    await broadcast_presence(player_id, "online")
                break

    except Exception as e:
        print("WS server client exception:", repr(e), flush=True)
    finally:
        WS_TO_PLAYER.pop(websocket, None)
        if player_id:
            current_online = ONLINE_BY_ID.get(player_id)
            if current_online and current_online.get("ws") == websocket:
                ONLINE_BY_ID.pop(player_id, None)
                await broadcast_presence(player_id, "offline")

        if room_code and room_code in ROOMS:
            r = ROOMS[room_code]
            r["players"] = [p for p in r["players"] if p[0] != websocket]

            if len(r["players"]) == 1:
                remaining_ws, _ = r["players"][0]
                await send_json_safe(remaining_ws, {
                    "type": "opponent_left",
                    "player_name": player_name or "L'avversario",
                    "message": f"{player_name or 'L\'avversario'} ha abbandonato la partita."
                })
                del ROOMS[room_code]
            elif len(r["players"]) == 0:
                del ROOMS[room_code]


async def main():
    try:
        print(f"--> Avvio server sulla porta {PORT}...", flush=True)
        async with websockets.serve(handle_client, "0.0.0.0", PORT):
            print(f"--> Server WebSocket pronto e attivo sulla porta {PORT}!", flush=True)
            await asyncio.Future()
    except Exception as e:
        print(f"--> CRASH DEL SERVER: {e}", flush=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        print(f"--> ERRORE INIZIALIZZAZIONE: {e}", flush=True)
