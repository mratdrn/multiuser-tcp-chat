import argparse
import json
import socket
import sys
import threading

BUF_SIZE = 4096

# message framing helpers
def encode_msg(obj: dict) -> bytes:
    return (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")


def send_to(sock: socket.socket, obj: dict) -> bool:
    try:
        sock.sendall(encode_msg(obj))
        return True
    except (OSError, BrokenPipeError):
        return False


class ChatClient:

    def __init__(self, nickname: str, host: str, port: int):
        self.nickname  = nickname  # requested nickname
        self.host      = host      # server ip
        self.port      = port      # server tcp port
        self.sock      = None      # tcp socket
        self.connected = False     # connection state flag
        self.assigned  = None      # server assigned nickname
        self.users     = []        # online user list
        self._lock     = threading.Lock()  # print output lock

    # connect and register
    def connect(self):
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.connect((self.host, self.port))
            self.connected = True
        except (OSError, ConnectionRefusedError) as e:
            print(f"[ERROR] Could not connect to server ({self.host}:{self.port}): {e}")
            sys.exit(1)

        send_to(self.sock, {"type": "REGISTER", "nickname": self.nickname})

        buffer = ""
        while True:
            chunk = self.sock.recv(BUF_SIZE)
            if not chunk:
                print("[ERROR] Server closed connection during registration.")
                sys.exit(1)

            buffer += chunk.decode("utf-8", errors="replace")
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()
                if not line:
                    continue

                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    continue

                if msg.get("type") == "ASSIGNED":
                    self.assigned = msg["nickname"]
                    print(f"\n✓ Connected successfully! Your nickname: [{self.assigned}]")
                    print("Available Commands:")
                    print("  - Public message : Type your message and press Enter.")
                    print("  - Private message: /msg <nickname> <message>")
                    print("  - User list      : /users")
                    print("  - Exit           : /exit\n")
                    return

                elif msg.get("type") == "ERROR":
                    print(f"[REGISTRATION REJECTED] {msg.get('text')}")
                    sys.exit(1)

    # handle incoming messages
    def _handle_incoming(self, msg: dict):
        t = msg.get("type", "")

        if t == "MESSAGE":
            frm  = msg.get("from", "?")
            text = msg.get("text", "")
            ts   = msg.get("ts", "")
            with self._lock:
                print(f"\r[{ts}] {frm}: {text}")

        elif t == "PRIVATE":
            frm  = msg.get("from", "?")
            text = msg.get("text", "")
            ts   = msg.get("ts", "")
            with self._lock:
                print(f"\r[{ts}] [PRIVATE ← {frm}]: {text}")

        elif t == "PRIVATE_SENT":
            to   = msg.get("to", "?")
            text = msg.get("text", "")
            ts   = msg.get("ts", "")
            with self._lock:
                print(f"\r[{ts}] [PRIVATE → {to}]: {text}")

        elif t == "USER_LIST":
            self.users = msg.get("users", [])
            with self._lock:
                print(f"\r[User list updated] {', '.join(self.users)}")

        elif t == "JOIN":
            nick = msg.get("nickname", "?")
            ts   = msg.get("ts", "")
            with self._lock:
                print(f"\r[{ts}] *** {nick} joined the chat ***")

        elif t == "LEAVE":
            nick = msg.get("nickname", "?")
            ts   = msg.get("ts", "")
            with self._lock:
                print(f"\r[{ts}] *** {nick} left the chat ***")

        elif t == "ERROR":
            with self._lock:
                print(f"\r[ERROR] {msg.get('text', '')}")

        elif t == "RATE_LIMIT":
            with self._lock:
                print(f"\r[⚠️ RATE LIMIT] {msg.get('text', '')}")

    # receiver loop (main thread)
    def _recv_loop(self):
        buffer = ""
        try:
            while self.connected:
                chunk = self.sock.recv(BUF_SIZE)
                if not chunk:
                    break

                buffer += chunk.decode("utf-8", errors="replace")

                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        msg = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    self._handle_incoming(msg)

        except (OSError, ConnectionResetError):
            pass
        finally:
            self.connected = False
            print("\n[Connection to server lost. Closing application...]")

    # input loop (daemon thread)
    def _input_loop(self):
        while self.connected:
            try:
                line = input()
            except (EOFError, KeyboardInterrupt):
                break

            line = line.strip()
            if not line:
                continue

            if line.lower() == "/exit":
                send_to(self.sock, {"type": "EXIT"})
                self.connected = False
                break

            elif line.lower() == "/users":
                with self._lock:
                    if self.users:
                        print(f"[Active users ({len(self.users)})] {', '.join(self.users)}")
                    else:
                        print("[Info] User list not received from server yet.")

            elif line.startswith("/msg "):
                parts = line.split(" ", 2)
                if len(parts) < 3:
                    with self._lock:
                        print("[Usage error] Format: /msg <nickname> <message>")
                    continue
                to_user   = parts[1]
                user_text = parts[2]
                send_to(self.sock, {"type": "PRIVATE", "to": to_user, "text": user_text})

            elif line.startswith("/"):
                with self._lock:
                    print("[Unknown command] Available commands: /msg, /users, /exit")

            else:
                send_to(self.sock, {"type": "PUBLIC", "text": line})

    # run client
    def run(self):
        self.connect()

        input_thread = threading.Thread(
            target=self._input_loop,
            daemon=True,
            name="ClientInputThread"
        )
        input_thread.start()

        self._recv_loop()

        try:
            self.sock.close()
        except OSError:
            pass
        print("Chat closed.")


def main():
    parser = argparse.ArgumentParser(
        description="Multi-User Chat Client"
    )
    parser.add_argument("--nickname", required=True,
                        help="Nickname to use in chat (required)")
    parser.add_argument("--host", default="localhost",
                        help="Server address to connect (default: localhost)")
    parser.add_argument("--port", type=int, default=5000,
                        help="Server TCP port (default: 5000)")
    args = parser.parse_args()

    client = ChatClient(
        nickname=args.nickname,
        host=args.host,
        port=args.port,
    )
    client.run()


if __name__ == "__main__":
    main()
