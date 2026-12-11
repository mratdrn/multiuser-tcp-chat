import argparse
import asyncio
import http.server
import json
import logging
import os
import socket
import socketserver
import threading
import time
from datetime import datetime
import websockets

# rule for listening ip and ports to be configurable with default values
DEFAULT_CHAT_PORT  = 5000  # main port for clients to connect
DEFAULT_HTTP_PORT  = 8080  # http port to access monitor.html page from browser
DEFAULT_WS_PORT    = 8765  # websocket port
DEFAULT_RELAY_PORT = 5001  # separate port to distinguish relay traffic from direct clients
LOG_FILE           = "chat_server.log"  # local text file
BUF_SIZE           = 4096

# rate limit policy setup
RATE_WINDOW  = 10   # time window to check 10 seconds
RATE_MAX     = 5    # maximum number of messages a user can send
MUTE_SECONDS = 15   # temporary user mute duration
 

# Shared client registry across per-client threads
clients = {}
clients_lock = threading.Lock()

# Connected WebSocket monitoring clients
monitoring_clients = set()
monitoring_lock = asyncio.Lock()

message_count = 0
count_lock = threading.Lock() 

_ws_loop: asyncio.AbstractEventLoop | None = None



def setup_logging():      # logging system
    
    fmt = "%(asctime)s [%(levelname)s] %(message)s"
    logging.basicConfig(
        level=logging.INFO,
        format=fmt,
        handlers=[
            logging.FileHandler(LOG_FILE, encoding="utf-8"), 
            logging.StreamHandler(), 
             # save as utf and print to screen

        ],
    )

 
# instead of pickle in class we convert data to json and add '\n' to the end, 
# so message boundaries are not mixed on receiver side (tcp stream separation)
def encode_msg(obj: dict) -> bytes:
    return (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")


# Protect with try-except so the server does not crash if a client disconnects abruptly
def send_to(sock: socket.socket, obj: dict) -> bool:
    try:
        sock.sendall(encode_msg(obj))
        return True
    except (OSError, BrokenPipeError):
        return False


# to add timestamp to messages with server time
def ts() -> str:
    return datetime.now().strftime("%H:%M:%S")


# websocket live monitoring functions 
def push_event(event: dict):

    if _ws_loop is None or _ws_loop.is_closed():
        return
    asyncio.run_coroutine_threadsafe(_broadcast_event(event), _ws_loop)


async def _broadcast_event(event: dict):
   
    if not monitoring_clients:
        return
    data = json.dumps(event, ensure_ascii=False)
    for ws in list(monitoring_clients):
        try:
            await ws.send(data)
        except Exception:
            pass  

# nickname setup
def _get_all_nicknames() -> list[str]:
    return [info["nickname"] for info in clients.values()]


def _assign_nickname(requested: str, is_relay: bool = False) -> str:

    if not is_relay and requested.startswith("*"):
        requested = requested.lstrip("*") or "User"

    base = requested
    candidate = base
    counter = 1
    existing = _get_all_nicknames()


    while candidate in existing:
        if is_relay and base.startswith("*"):

            candidate = base[0] + base[1:] + str(counter)
        else:
            candidate = base + str(counter)
        counter += 1

    return candidate


# rate limiting setup
# per user rate limit

def _check_rate_limit(info: dict) -> bool:
    now = time.time()

    if now < info.get("muted_until", 0):
        return False

    info["msg_times"] = [t for t in info["msg_times"] if now - t < RATE_WINDOW]

    if len(info["msg_times"]) >= RATE_MAX:
        info["muted_until"] = now + MUTE_SECONDS  
        info["msg_times"] = []               
        return False

    info["msg_times"].append(now)
    return True


# user list
def _broadcast_user_list():
    user_list = _get_all_nicknames()
    msg = {"type": "USER_LIST", "users": user_list}
    for sock in list(clients.keys()):
        send_to(sock, msg)


def handle_client(conn: socket.socket, addr: tuple, is_relay: bool = False):

    nickname = None
    buffer   = ""   # buffer to manage fragmentation

    try:
        conn.settimeout(30.0)

        while True:
            chunk = conn.recv(BUF_SIZE)
            if not chunk:
                return  

            buffer += chunk.decode("utf-8", errors="replace")

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)  # take first line, leave rest in buffer
                line = line.strip()
                if not line:
                    continue

                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    send_to(conn, {"type": "ERROR", "text": "Invalid JSON format"})
                    continue

                # first message must be of type REGISTER
                if msg.get("type") != "REGISTER":
                    send_to(conn, {"type": "ERROR", "text": "REGISTER message must be sent first"})
                    continue

                requested = str(msg.get("nickname", "User")).strip() or "User"

                with clients_lock:
                    nickname = _assign_nickname(requested, is_relay=is_relay)
                    clients[conn] = {
                        "nickname"   : nickname,
                        "addr"       : addr,
                        "msg_times"  : [],
                        "muted_until": 0.0,
                    }
                    send_to(conn, {"type": "ASSIGNED", "nickname": nickname})
                    _broadcast_user_list()
                    join_msg = {"type": "JOIN", "nickname": nickname, "ts": ts()}
                    for s, info in clients.items():
                        if s != conn:
                            send_to(s, join_msg)
                logging.info("Connected: %s @ %s (relay=%s)", nickname, addr, is_relay)
                push_event({"event": "connect", "nickname": nickname, "addr": str(addr), "ts": ts()})
                break
            else:
                continue
            break

        conn.settimeout(None)

        while True:
            chunk = conn.recv(BUF_SIZE)
            if not chunk:
                break  

            buffer += chunk.decode("utf-8", errors="replace")

            # process as complete messages accumulate in buffer
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()
                if not line:
                    continue

                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    send_to(conn, {"type": "ERROR", "text": "Invalid JSON format"})
                    continue

                msg_type = msg.get("type", "")

                if msg_type == "EXIT":
                    logging.info("Client disconnected normally: %s", nickname)
                    return  

                # Broadcast public message
                elif msg_type == "PUBLIC":
                    text = str(msg.get("text", "")).strip()
                    if not text:
                        continue

                    with clients_lock:
                        info = clients.get(conn)
                        if info is None:
                            break

                        # rate limit check:
                        if not _check_rate_limit(info):
                            remaining = int(info["muted_until"] - time.time())
                            notice = f"Rate limit exceeded! You are muted for {remaining} seconds."
                            send_to(conn, {"type": "RATE_LIMIT", "text": notice})
                            logging.warning("Rate limit exceeded: %s", nickname)
                            push_event({"event": "rate_limit", "nickname": nickname, "ts": ts()})
                            continue

                        with count_lock:
                            global message_count
                            message_count += 1
                            current_count = message_count

                        out = {"type": "MESSAGE", "from": nickname, "text": text, "ts": ts()}
                        for s in list(clients.keys()):
                            send_to(s, out)

                    logging.info("[PUBLIC] %s: %s", nickname, text)
                    push_event({"event": "public", "from": nickname, "text": text, "ts": ts(), "msg_count": current_count})

                # sending private message 
                elif msg_type == "PRIVATE":
                    to   = str(msg.get("to", "")).strip()
                    text = str(msg.get("text", "")).strip()
                    if not to or not text:
                        continue

                    with clients_lock:
                        info = clients.get(conn)
                        if info is None:
                            break

                        if not _check_rate_limit(info):
                            remaining = int(info["muted_until"] - time.time())
                            notice = f"Rate limit exceeded! You are muted for {remaining} seconds."
                            send_to(conn, {"type": "RATE_LIMIT", "text": notice})
                            logging.warning("Rate limit exceeded: %s", nickname)
                            push_event({"event": "rate_limit", "nickname": nickname, "ts": ts()})
                            continue

                        # find target user
                        target_sock = None
                        for s, inf in clients.items():
                            if inf["nickname"] == to:
                                target_sock = s
                                break

                        if target_sock is None:
                            send_to(conn, {"type": "ERROR", "text": f"'{to}' is not connected."})
                            logging.info("[PRIVATE-FAIL] %s -> %s (User offline)", nickname, to)
                            continue

                        with count_lock:
                            message_count += 1
                            current_count = message_count

                        # deliver only to relevant recipient
                        priv_out = {"type": "PRIVATE", "from": nickname, "text": text, "ts": ts()}
                        send_to(target_sock, priv_out)

                        send_to(conn, {"type": "PRIVATE_SENT", "to": to, "text": text, "ts": ts()})

                    logging.info("[PRIVATE] %s -> %s: %s", nickname, to, text)
                    push_event({"event": "private", "from": nickname, "to": to, "ts": ts(), "msg_count": current_count})

                else:
                    send_to(conn, {"type": "ERROR", "text": f"Unknown message type: {msg_type}"})

    except (OSError, ConnectionResetError) as e:
        if nickname:
            logging.warning("Socket error (%s): %s", nickname, e)
    finally:

        # Safely remove disconnected user and notify remaining clients
        if nickname:
            with clients_lock:
                clients.pop(conn, None) 
                leave_msg = {"type": "LEAVE", "nickname": nickname, "ts": ts()}
                for s in list(clients.keys()):
                    send_to(s, leave_msg)
                _broadcast_user_list()

            logging.info("Left: %s @ %s", nickname, addr)
            push_event({"event": "disconnect", "nickname": nickname, "addr": str(addr), "ts": ts()})

        # close socket:
        try:
            conn.close()
        except OSError:
            pass


# tcp listening loop
def run_chat_server(host: str, port: int, relay_port: int):

    chat_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    chat_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    chat_sock.bind((host, port))
    chat_sock.listen(10)
    logging.info("Chat server listening on TCP port: %s:%d", host, port)

    relay_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    relay_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    relay_sock.bind((host, relay_port))
    relay_sock.listen(10)
    logging.info("Relay listening port active: %s:%d", host, relay_port)

    def accept_loop(srv_sock: socket.socket, is_relay: bool):

        while True:
            try:
                conn, addr = srv_sock.accept()
                t = threading.Thread(
                    target=handle_client,
                    args=(conn, addr, is_relay),
                    daemon=True, # made daemon so threads do not hang when server closes
                )
                t.start()
            except OSError:
                break

    threading.Thread(target=accept_loop, args=(chat_sock, False), daemon=True, name="ChatAccept").start()
    threading.Thread(target=accept_loop, args=(relay_sock, True),  daemon=True, name="RelayAccept").start()


# http monitoring servers
async def monitoring_ws_handler(websocket):

    global monitoring_clients
    async with monitoring_lock:
        monitoring_clients.add(websocket)

    with clients_lock:
        users = _get_all_nicknames()
    with count_lock:
        cnt = message_count

    try:
        await websocket.send(json.dumps({
            "event"    : "init",
            "users"    : users,
            "msg_count": cnt,
            "ts"       : ts(),
        }))
        await websocket.wait_closed()
    finally:
        async with monitoring_lock:
            monitoring_clients.discard(websocket)

async def run_ws_server(host: str, ws_port: int):
   
    async with websockets.serve(monitoring_ws_handler, host, ws_port):
        logging.info("WebSocket monitoring service active: ws://%s:%d", host, ws_port)
        await asyncio.Future()  # Run indefinitely


def run_monitoring(host: str, http_port: int, ws_port: int):
    global _ws_loop

    # http server to serve monitor.html file to browser
    script_dir = os.path.dirname(os.path.abspath(__file__))

    class SilentHandler(http.server.SimpleHTTPRequestHandler):
        def log_message(self, format, *args):
            pass 

        def translate_path(self, path):
            import posixpath, urllib.parse
            path = posixpath.normpath(urllib.parse.unquote(path))
            words = path.split('/')
            words = filter(None, words)
            result = script_dir
            for word in words:
                result = os.path.join(result, word)
            return result

# start http with socketserver 
    def start_http():
        with socketserver.TCPServer((host, http_port), SilentHandler) as httpd:
            logging.info("HTTP monitoring page live: http://%s:%d/monitor.html", host, http_port)
            httpd.serve_forever()

    threading.Thread(target=start_http, daemon=True, name="MonitorHTTP").start()

    def start_ws_loop():
        global _ws_loop
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _ws_loop = loop
        loop.run_until_complete(run_ws_server(host, ws_port))

    threading.Thread(target=start_ws_loop, daemon=True, name="MonitorWS").start()



def main():
    setup_logging()

    parser = argparse.ArgumentParser(
        description="Multi-User Chat Server"
    )
    parser.add_argument("--host",       default="0.0.0.0",
                        help="IP address to listen on (default: 0.0.0.0)")
    parser.add_argument("--chat-port",  type=int, default=DEFAULT_CHAT_PORT,
                        help=f"TCP chat port (default: {DEFAULT_CHAT_PORT})")
    parser.add_argument("--http-port",  type=int, default=DEFAULT_HTTP_PORT,
                        help=f"HTTP monitoring port (default: {DEFAULT_HTTP_PORT})")
    parser.add_argument("--ws-port",    type=int, default=DEFAULT_WS_PORT,
                        help=f"WebSocket monitoring port (default: {DEFAULT_WS_PORT})")
    parser.add_argument("--relay-port", type=int, default=DEFAULT_RELAY_PORT,
                        help=f"Relay TCP port (default: {DEFAULT_RELAY_PORT})")
    args = parser.parse_args()

    # start interface and live monitoring services first
    run_monitoring(args.host, args.http_port, args.ws_port)
    time.sleep(0.5)  # Allow event loop to initialize

    # start listening on main tcp chat sockets
    run_chat_server(args.host, args.chat_port, args.relay_port)

    logging.info("Chat server is ready. Press Ctrl+C to shut down.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Shutdown signal received. Terminating server...")


if __name__ == "__main__":
    main()

