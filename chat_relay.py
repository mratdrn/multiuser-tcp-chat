import argparse
import json
import socket
import threading

BUF_SIZE = 4096

DEFAULT_RELAY_LISTEN_PORT = 4999
DEFAULT_SERVER_HOST       = "localhost"
DEFAULT_SERVER_RELAY_PORT = 5001


def encode_msg(obj: dict) -> bytes:
    return (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")


# forward bytes both directions
def forward_forever(src: socket.socket, dst: socket.socket):
    try:
        while True:
            data = src.recv(BUF_SIZE)
            if not data:
                break
            dst.sendall(data)
    except (OSError, BrokenPipeError):
        pass
    finally:
        try:
            src.close()
        except OSError:
            pass
        try:
            dst.close()
        except OSError:
            pass


def handle_relay_client(client_sock: socket.socket, client_addr: tuple,
                        server_host: str, server_relay_port: int):
    print(f"[Relay] New client connected: {client_addr}")

    try:
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.connect((server_host, server_relay_port))
    except (OSError, ConnectionRefusedError) as e:
        print(f"[Relay Error] Could not connect to main server ({server_host}:{server_relay_port}): {e}")
        client_sock.close()
        return

    buffer = ""
    registered = False

    try:
        client_sock.settimeout(30.0)

        while not registered:
            chunk = client_sock.recv(BUF_SIZE)
            if not chunk:
                return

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

                if msg.get("type") == "REGISTER":
                    requested = str(msg.get("nickname", "User")).strip()

                    if requested.startswith("*"):
                        err = encode_msg({
                            "type": "ERROR",
                            "text": "Relay clients cannot choose nicknames starting with * prefix."
                        })
                        client_sock.sendall(err)
                        client_sock.close()
                        server_sock.close()
                        return

                    # prepend * prefix for relayed client
                    relayed_nickname = "*" + requested
                    msg["nickname"] = relayed_nickname

                    server_sock.sendall(encode_msg(msg))
                    print(f"[Relay] Nickname rewritten: {requested} -> {relayed_nickname}")
                    registered = True
                    break

        client_sock.settimeout(None)

        if buffer:
            server_sock.sendall(buffer.encode("utf-8"))

        t1 = threading.Thread(
            target=forward_forever,
            args=(client_sock, server_sock),
            daemon=True,
            name=f"Relay-C2S-{client_addr}"
        )
        t2 = threading.Thread(
            target=forward_forever,
            args=(server_sock, client_sock),
            daemon=True,
            name=f"Relay-S2C-{client_addr}"
        )

        t1.start()
        t2.start()

        t1.join()
        t2.join()

    except (OSError, ConnectionResetError) as e:
        print(f"[Relay Socket Error] ({client_addr}): {e}")
    finally:
        print(f"[Relay] Client disconnected and sockets cleaned up: {client_addr}")
        try:
            client_sock.close()
        except OSError:
            pass
        try:
            server_sock.close()
        except OSError:
            pass


# relay server loop
def run_relay(listen_host: str, listen_port: int,
              server_host: str, server_relay_port: int):
    relay_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    relay_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    relay_sock.bind((listen_host, listen_port))
    relay_sock.listen(10)

    print("=" * 65)
    print(f"[*] Chat Relay Service Started")
    print(f"[*] Listening Local Port    : {listen_host}:{listen_port}")
    print(f"[*] Upstream Server         : {server_host}:{server_relay_port}")
    print("=" * 65)

    while True:
        try:
            client_sock, client_addr = relay_sock.accept()
            t = threading.Thread(
                target=handle_relay_client,
                args=(client_sock, client_addr, server_host, server_relay_port),
                daemon=True,
            )
            t.start()
        except OSError:
            break


def main():
    parser = argparse.ArgumentParser(
        description="Chat Relay"
    )
    parser.add_argument("--listen-host", default="0.0.0.0",
                        help="IP address for relay to listen on (default: 0.0.0.0)")
    parser.add_argument("--listen-port", type=int, default=DEFAULT_RELAY_LISTEN_PORT,
                        help=f"Relay listening port (default: {DEFAULT_RELAY_LISTEN_PORT})")
    parser.add_argument("--server-host", default=DEFAULT_SERVER_HOST,
                        help=f"Main server IP address (default: {DEFAULT_SERVER_HOST})")
    parser.add_argument("--server-relay-port", type=int, default=DEFAULT_SERVER_RELAY_PORT,
                        help=f"Main server relay accept port (default: {DEFAULT_SERVER_RELAY_PORT})")
    args = parser.parse_args()

    try:
        run_relay(args.listen_host, args.listen_port,
                  args.server_host, args.server_relay_port)
    except KeyboardInterrupt:
        print("\n[Relay] Shutdown signal received, stopping service...")


if __name__ == "__main__":
    main()
