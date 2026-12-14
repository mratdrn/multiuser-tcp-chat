<a id="english"></a>
**English** | [Türkçe](#turkce)

# Multi-User TCP Chat System

A lightweight, multi-threaded TCP chat system in Python featuring public and private messaging, a bidirectional TCP relay bridge, per-user rate limiting, and a real-time browser monitoring console powered by WebSockets.

## Features

- **Concurrent TCP Server:** One-thread-per-client architecture with a thread-safe client registry and newline-delimited JSON framing to handle TCP stream fragmentation.
- **Public & Private Messaging:** Broadcast messages to all connected users or send direct messages to specific nicknames.
- **Unique Nickname Resolution:** Resolves nickname collisions automatically (e.g., `Alex` → `Alex1`) and reserves the `*` prefix for relayed connections.
- **Per-User Rate Limiting:** Sliding-window limiter (`5` messages per `10` seconds) with a `15`-second temporary mute when exceeded.
- **TCP Relay Bridge:** Optional proxy (`chat_relay.py`) that prepends `*` to relayed nicknames during registration and forwards traffic bidirectionally.
- **Live WebSocket Monitoring:** Built-in HTTP + WebSocket server streaming real-time connection, messaging, and rate-limit events to `monitor.html`.

## Architecture

```text
Direct Client ──────────────────────────────────► TCP :5000 ┐
                                                            ├──► chat_server.py
Relay Client  ──► TCP :4999 ──► chat_relay.py ──► :5001 ────┘     ├── HTTP :8080 ──► monitor.html
                                                                  └── WS   :8765 ──► Live Events
```

## Project Structure

- `chat_server.py` — Core TCP chat server, rate limiter, file/console logger, and HTTP/WebSocket monitoring services.
- `chat_client.py` — Terminal-based TCP chat client with separate input and receiver threads.
- `chat_relay.py` — Bidirectional TCP relay proxy for forwarded client connections.
- `monitor.html` — Browser-based live monitoring console.
- `requirements.txt` — Python dependencies.

## Installation

Requires Python 3.11+.

```bash
python -m venv .venv
```

Activate the virtual environment:

- **Linux / macOS:**
  ```bash
  source .venv/bin/activate
  ```
- **Windows (PowerShell):**
  ```powershell
  .venv\Scripts\Activate.ps1
  ```

Install dependencies:

```bash
pip install -r requirements.txt
```

## Quick Start & Usage

### 1. Start the Chat Server

```bash
python chat_server.py
```

Default ports:

- **TCP Chat:** `5000`
- **TCP Relay Upstream:** `5001`
- **HTTP Monitor UI:** `http://localhost:8080/monitor.html`
- **WebSocket Stream:** `ws://localhost:8765`

All host and port values can be customized via CLI flags (`--host`, `--chat-port`, `--relay-port`, `--http-port`, `--ws-port`).

### 2. Open the Live Monitor (Optional)

Open `http://localhost:8080/monitor.html` in a browser to track active users, total processed messages, and live server events.

### 3. Connect Chat Clients

```bash
python chat_client.py --nickname Fatih
python chat_client.py --nickname Sultan
```

### 4. Connect Through the Relay (Optional)

Start the relay proxy (listens on port `4999` and forwards to `localhost:5001` by default):

```bash
python chat_relay.py
```

Connect a client through the relay port (its nickname is automatically prefixed with `*`):

```bash
python chat_client.py --nickname Mehmet --port 4999
```

## Example Session

```text
$ python chat_client.py --nickname Fatih

✓ Connected successfully! Your nickname: [Fatih]
Available Commands:
  - Public message : Type your message and press Enter.
  - Private message: /msg <nickname> <message>
  - User list      : /users
  - Exit           : /exit

[User list updated] Fatih, Sultan
[14:20:05] Sultan: Hey everyone!
[14:20:11] *** *Mehmet joined the chat ***
/msg *Mehmet Welcome via relay!
[14:20:18] [PRIVATE → *Mehmet]: Welcome via relay!
/users
[Active users (3)] Fatih, Sultan, *Mehmet
```

## Client Commands

| Command | Description |
|---|---|
| `<message>` | Broadcasts a public message to all connected users |
| `/msg <nickname> <message>` | Sends a private message to a specific user |
| `/users` | Displays the list of currently online users |
| `/exit` | Gracefully disconnects from the server |

## Wire Protocol

Messages are UTF-8 encoded JSON objects terminated by `\n`:

- **Client → Server:** `REGISTER`, `PUBLIC`, `PRIVATE`, `EXIT`
- **Server → Client:** `ASSIGNED`, `MESSAGE`, `PRIVATE`, `PRIVATE_SENT`, `USER_LIST`, `JOIN`, `LEAVE`, `RATE_LIMIT`, `ERROR`

## Screenshot

![Live WebSocket Monitoring Console](assets/monitor.png)

---

<a id="turkce"></a>
[English](#english) | **Türkçe**

# Çok Kullanıcılı TCP Sohbet Sistemi

Python ile geliştirilmiş; genel ve özel mesajlaşma, çift yönlü TCP relay köprüsü, kullanıcı bazlı hız sınırlandırma (rate limiting) ve WebSocket destekli canlı tarayıcı izleme konsolu sunan çoklu thread yapısında hafif bir TCP sohbet sistemidir.

## Özellikler

- **Eşzamanlı TCP Sunucusu:** İstemci başına bir thread mimarisi, thread-safe istemci kaydı ve TCP akış bölünmesini yönetmek için satır sonu (`\n`) ile ayrılmış JSON protokolü.
- **Genel ve Özel Mesajlaşma:** Bağlı tüm kullanıcılara genel mesaj gönderme veya belirli bir kullanıcıya doğrudan özel mesaj iletme.
- **Benzersiz Kullanıcı Adı Yönetimi:** İsim çakışmalarını otomatik olarak çözer (ör. `Alex` → `Alex1`) ve `*` önekini relay bağlantıları için ayırır.
- **Kullanıcı Bazlı Hız Sınırı:** Kayan pencere (sliding-window) limitleyici (`10` saniyede en fazla `5` mesaj); sınır aşıldığında `15` saniye geçici susturma uygular.
- **TCP Relay Köprüsü:** İsteğe bağlı ara proxy (`chat_relay.py`), kayıt aşamasında istemci adının başına `*` öneki ekler ve trafiği çift yönlü aktarır.
- **Canlı WebSocket İzleme:** Dahili HTTP + WebSocket sunucusu ile bağlantı, mesajlaşma ve rate-limit olaylarını gerçek zamanlı olarak `monitor.html` ekranına iletir.

## Mimari

```text
Doğrudan İstemci ───────────────────────────────► TCP :5000 ┐
                                                            ├──► chat_server.py
Relay İstemcisi  ──► TCP :4999 ──► chat_relay.py ──► :5001 ─┘     ├── HTTP :8080 ──► monitor.html
                                                                  └── WS   :8765 ──► Canlı Olaylar
```

## Proje Yapısı

- `chat_server.py` — Ana TCP sohbet sunucusu, rate limiter, dosya/konsol loglama ve HTTP/WebSocket izleme servisleri.
- `chat_client.py` — Ayrı girdi ve alıcı thread'leriyle çalışan terminal tabanlı TCP sohbet istemcisi.
- `chat_relay.py` — Yönlendirilen istemci bağlantıları için çift yönlü TCP relay proxy'si.
- `monitor.html` — Tarayıcı tabanlı canlı izleme konsolu.
- `requirements.txt` — Python bağımlılıkları.

## Kurulum

Python 3.11+ gerektirir.

```bash
python -m venv .venv
```

Sanal ortamı aktif edin:

- **Linux / macOS:**
  ```bash
  source .venv/bin/activate
  ```
- **Windows (PowerShell):**
  ```powershell
  .venv\Scripts\Activate.ps1
  ```

Bağımlılıkları yükleyin:

```bash
pip install -r requirements.txt
```

## Hızlı Başlangıç ve Kullanım

### 1. Sohbet Sunucusunu Başlatın

```bash
python chat_server.py
```

Varsayılan portlar:

- **TCP Sohbet:** `5000`
- **TCP Relay Üst Bağlantısı:** `5001`
- **HTTP İzleme Arayüzü:** `http://localhost:8080/monitor.html`
- **WebSocket Akışı:** `ws://localhost:8765`

Tüm host ve port değerleri CLI parametreleriyle (`--host`, `--chat-port`, `--relay-port`, `--http-port`, `--ws-port`) özelleştirilebilir.

### 2. Canlı İzleme Ekranını Açın (İsteğe Bağlı)

Aktif kullanıcıları, işlenen toplam mesaj sayısını ve canlı sunucu olaylarını izlemek için tarayıcıda `http://localhost:8080/monitor.html` adresini açın.

### 3. Sohbet İstemcilerini Bağlayın

```bash
python chat_client.py --nickname Fatih
python chat_client.py --nickname Sultan
```

### 4. Relay Üzerinden Bağlanın (İsteğe Bağlı)

Relay servisini başlatın (varsayılan olarak `4999` portunu dinler ve `localhost:5001` adresine yönlendirir):

```bash
python chat_relay.py
```

İstemciyi relay portu üzerinden bağlayın (kullanıcı adının başına otomatik olarak `*` öneki eklenir):

```bash
python chat_client.py --nickname Mehmet --port 4999
```

## Örnek Oturum

```text
$ python chat_client.py --nickname Fatih

✓ Connected successfully! Your nickname: [Fatih]
Available Commands:
  - Public message : Type your message and press Enter.
  - Private message: /msg <nickname> <message>
  - User list      : /users
  - Exit           : /exit

[User list updated] Fatih, Sultan
[14:20:05] Sultan: Hey everyone!
[14:20:11] *** *Mehmet joined the chat ***
/msg *Mehmet Welcome via relay!
[14:20:18] [PRIVATE → *Mehmet]: Welcome via relay!
/users
[Active users (3)] Fatih, Sultan, *Mehmet
```

## İstemci Komutları

| Komut | Açıklama |
|---|---|
| `<mesaj>` | Bağlı tüm kullanıcılara genel mesaj gönderir |
| `/msg <kullanıcı_adı> <mesaj>` | Belirli bir kullanıcıya özel mesaj gönderir |
| `/users` | Çevrimiçi kullanıcıların listesini görüntüler |
| `/exit` | Sunucuyla bağlantıyı güvenli şekilde sonlandırır |

## İletişim Protokolü

Mesajlar `\n` ile sonlandırılmış UTF-8 kodlu JSON nesneleridir:

- **İstemci → Sunucu:** `REGISTER`, `PUBLIC`, `PRIVATE`, `EXIT`
- **Sunucu → İstemci:** `ASSIGNED`, `MESSAGE`, `PRIVATE`, `PRIVATE_SENT`, `USER_LIST`, `JOIN`, `LEAVE`, `RATE_LIMIT`, `ERROR`

## Ekran Görüntüsü

![Canlı WebSocket İzleme Paneli](assets/monitor.png)
