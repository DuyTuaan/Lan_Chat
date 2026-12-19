import os
import socket
import sys
import threading
import time

from prompt_toolkit import PromptSession
from prompt_toolkit.patch_stdout import patch_stdout


# ==============================================================================
# 1. Cấu hình & Trạng thái toàn cục
# ==============================================================================
def get_my_name():
    raw_name = sys.argv[1] if len(sys.argv) > 1 else input("Enter your name: ")
    # "|" dùng tách các trường giao thức và "@" dùng tách name@ip trong /chat nên không được nằm trong tên.
    name = raw_name.strip().replace("|", "_").replace("@", "_")
    if not name:
        print("Name cannot be empty.")
        sys.exit(1)
    if name.isdigit():
        print("Name cannot contain only digits.")
        sys.exit(1)
    return name


MY_NAME = get_my_name()
MY_STATUS = "online"

UDP_PORT = 9999
OFFLINE_WAITING_TIME = 10
CHUNK_SIZE = 4096
DOWNLOAD_DIR = "downloads"
DUPLICATE_WINDOW = 3.0      # giây: hai kết nối mở cách nhau dưới ngưỡng này = hai bên /chat cùng lúc
FILE_TRANSFER_TIMEOUT = 15  # giây: thời gian chờ tối đa khi gửi/nhận file bị treo kết nối

peer_list = {}          # {(name, ip): {"name", "ip", "tcp_port", "status", "last_seen"}}
unread_msg_list = {}    # {(name, ip): [str]}
chat_history = {}       # {(name, ip): [str]}
tcp_socket_list = {}    # {(name, ip): socket}
conn_meta = {}          # {socket: (cổng_đích (ip, port), thời_điểm_tạo)}

cur_connect = None
cur_user = None         # tuple (name, ip) hoặc None
lock = threading.Lock()


def setup_sockets():
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if hasattr(socket, "SO_REUSEPORT"):
        udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    try:
        udp_sock.bind(("", UDP_PORT))
    except OSError as e:
        print(f"[!] Cannot bind UDP port {UDP_PORT}: {e}")
        sys.exit(1)

    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.bind(("", 0))
    tcp_port = tcp_sock.getsockname()[1]
    tcp_sock.listen(10)
    return udp_sock, tcp_sock, tcp_port


UDP_SOCKET, TCP_SOCKET, TCP_PORT = setup_sockets()

# ==============================================================================
# 2. Hàm xử lý Giao thức & Truyền dữ liệu
# ==============================================================================
def get_header(conn, max_header_len=512):
    buf = bytearray()
    try:
        while True:
            byte = conn.recv(1)
            if not byte:
                return None
            if byte == b"|":
                return buf.decode("utf-8")
            buf.extend(byte)
            if len(buf) > max_header_len:
                return None
    except (OSError, UnicodeDecodeError):
        return None


def receive_exact(conn, size):
    buf = bytearray()
    while len(buf) < size:
        chunk = conn.recv(size - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return buf


# Giao thức: MSG|LEN|<utf8_bytes>  và  BYE|
def send_message(conn, msg):
    msg_bytes = msg.encode("utf-8")
    header = f"MSG|{len(msg_bytes)}|".encode("utf-8")
    conn.sendall(header + msg_bytes)


def send_bye(conn):
    try:
        conn.sendall(b"BYE|")
    except OSError:
        pass


def close_socket(conn, say_bye=False):
    """Đóng socket chủ động: gửi BYE (nếu cần), đóng chiều gửi rồi đóng socket."""
    if say_bye:
        send_bye(conn)
    try:
        conn.shutdown(socket.SHUT_WR)
    except OSError:
        pass
    try:
        conn.close()
    except OSError:
        pass


def get_message(conn):
    msg_type = get_header(conn)
    if not msg_type:
        return None, None
    if msg_type == "BYE":
        return "BYE", None
    if msg_type != "MSG":
        print("Invalid Type Protocol")
        return None, None

    size = get_header(conn)
    if not size or not size.isdecimal():
        print("Invalid Size Protocol")
        return None, None

    msg = receive_exact(conn, int(size))
    if msg is None:
        return None, None
    try:
        return "MSG", msg.decode("utf-8")
    except UnicodeDecodeError:
        return None, None


def report_progress(label, done, total, next_percent):
    if total <= 0:
        return next_percent
    percent = (done * 100) // total
    if percent >= next_percent:
        print(f"[*] {label}: {percent}%")
        return (percent // 10 + 1) * 10
    return next_percent


# ==============================================================================
# 3. Khám phá Peer qua UDP & Kiểm tra trạng thái
# ==============================================================================
# Giao thức: HELLO|NAME|TCP_PORT|STATUS
def broadcast_presence():
    with lock:
        broadcast_msg = f"HELLO|{MY_NAME}|{TCP_PORT}|{MY_STATUS}"
    UDP_SOCKET.sendto(broadcast_msg.encode("utf-8"), ("255.255.255.255", UDP_PORT))


def udp_broadcast_loop():
    while True:
        try:
            broadcast_presence()
        except OSError:
            if UDP_SOCKET.fileno() == -1:
                break
        time.sleep(3)


def udp_listen_loop():
    while True:
        try:
            raw, addr = UDP_SOCKET.recvfrom(1024)
            parts = raw.decode("utf-8").split("|")
            if len(parts) != 4 or parts[0] != "HELLO":
                continue
            name, tcp_port, status = parts[1], int(parts[2]), parts[3]
        except OSError:
            if UDP_SOCKET.fileno() == -1:   # Socket đã bị đóng
                break
            continue
        except (UnicodeDecodeError, ValueError):
            continue

        if name == MY_NAME and tcp_port == TCP_PORT:
            continue

        peer_key = (name, addr[0])
        info = {
            "name": name,
            "ip": addr[0],
            "tcp_port": tcp_port,
            "status": status,
            "last_seen": time.time(),
        }
        with lock:
            if peer_key not in peer_list or peer_list[peer_key]["status"] != status:
                print(f"[{name}] ({addr[0]}) is {status}")
            peer_list[peer_key] = info


def status_check_loop():
    while True:
        with lock:
            now = time.time()
            for key, user in list(peer_list.items()):
                if now - user["last_seen"] >= OFFLINE_WAITING_TIME:
                    print(f"[{user['name']}] ({user['ip']}) is offline")
                    del peer_list[key]
        time.sleep(3)


# ==============================================================================
# 4. Kết nối TCP Chat & Truyền File
# ==============================================================================
def register_connection(peer_key, conn, dest):
    """Lưu socket mới cho peer_key. Nếu 2 người /chat cùng lúc (< 3s), giữ socket có (ip, port) nhỏ hơn."""
    global cur_connect
    now = time.time()
    dropped_conn = None

    with lock:
        conn_meta[conn] = (dest, now)
        old_conn = tcp_socket_list.get(peer_key)

        if old_conn is None or old_conn is conn:
            # Chưa có kết nối cũ -> giữ kết nối mới.
            kept_conn = conn
        else:
            old_dest, old_time = conn_meta.get(old_conn, (None, 0.0))
            is_simultaneous = (old_dest is not None) and (now - old_time < DUPLICATE_WINDOW)

            if is_simultaneous and old_dest < dest:
                # 2 bên /chat cùng lúc và socket cũ có (ip, port) nhỏ hơn -> giữ cũ, đóng mới.
                kept_conn = old_conn
                dropped_conn = conn
            else:
                # Kết nối cũ đã quá 3s (reconnect) hoặc socket mới có (ip, port) nhỏ hơn -> giữ mới, đóng cũ.
                kept_conn = conn
                dropped_conn = old_conn

        tcp_socket_list[peer_key] = kept_conn
        unread_msg_list.setdefault(peer_key, [])
        if cur_user == peer_key:
            cur_connect = kept_conn

    if dropped_conn is not None:
        close_socket(dropped_conn, say_bye=False)
    return kept_conn


def handle_connect(conn, peer_key):
    """Nhận tin nhắn chat từ một kết nối (đồng thời đọc hết các kết nối đang chờ đóng)."""
    global cur_connect, cur_user
    name, ip = peer_key
    reason = "disconnected"
    try:
        while True:
            try:
                kind, msg = get_message(conn)
                if kind == "BYE":
                    reason = "BYE"
                    break
                if kind != "MSG":
                    break
                with lock:
                    line = f"[{name}] {msg}"
                    chat_history.setdefault(peer_key, []).append(line)
                    if cur_user == peer_key:
                        print(line)
                    else:
                        msgs = unread_msg_list.setdefault(peer_key, [])
                        msgs.append(line)
                        print(f"[*] {len(msgs)} unread message from [{name}] ({ip})")
            except OSError:
                break
    finally:
        conn.close()
        with lock:
            # Nếu conn không còn trong tcp_socket_list tức là chính mình đã chủ động đóng trước đó -> im lặng.
            still_registered = (tcp_socket_list.get(peer_key) is conn)
            if still_registered:
                tcp_socket_list.pop(peer_key, None)
            conn_meta.pop(conn, None)
            was_current = cur_connect is conn
            if was_current:
                cur_connect = cur_user = None
            if still_registered:
                action = "left the chat" if reason == "BYE" else "disconnected"
                if was_current:
                    print(
                        f"[!] [{name}] ({ip}) {action}.\nReturned to main prompt.\n"
                        "Use /chat <name|number|name@ip> to chat again."
                    )
                elif reason != "BYE":
                    print(f"[!] [{name}] ({ip}) disconnected.")


def open_unique_file(directory, filename):
    """Tạo file mới không ghi đè; mode "xb" báo FileExistsError nếu tên đã tồn tại."""
    base, ext = os.path.splitext(filename)
    counter = 0
    while True:
        name = filename if counter == 0 else f"{base} ({counter}){ext}"
        path = os.path.join(directory, name)
        try:
            return open(path, "xb"), path
        except FileExistsError:
            counter += 1


def sanitize_filename(filename):
    """Chỉ giữ lại tên file gốc và thay các ký tự bị cấm trên Windows thành '_'."""
    name = os.path.basename(filename)
    for bad_char in '<>:"/\\|?*':
        name = name.replace(bad_char, "_")
    return name or "received_file"


def handle_receive_file(conn, peer_key, filename, filesize):
    name, ip = peer_key
    safe_name = sanitize_filename(filename)
    save_path = None

    remaining = filesize
    received = 0
    next_percent = 10
    completed = False
    try:
        conn.settimeout(FILE_TRANSFER_TIMEOUT)
        os.makedirs(DOWNLOAD_DIR, exist_ok=True)
        f, save_path = open_unique_file(DOWNLOAD_DIR, safe_name)
        with f:
            while remaining > 0:
                chunk = conn.recv(min(CHUNK_SIZE, remaining))
                if not chunk:
                    break
                f.write(chunk)
                remaining -= len(chunk)
                received += len(chunk)
                next_percent = report_progress(
                    f"Receiving [{safe_name}] from [{name}] ({ip})", received, filesize, next_percent
                )

        if remaining == 0:
            completed = True
            try:
                conn.sendall(b"OK|")
            except OSError:
                pass
            print(f"[*] Received file [{save_path}] ({filesize} bytes) from [{name}] ({ip})")
        else:
            try:
                conn.sendall(b"ERR|")
            except OSError:
                pass
            print(f"[!] File transfer [{safe_name}] from [{name}] ({ip}) incomplete")
    except socket.timeout:
        try:
            conn.sendall(b"ERR|")
        except OSError:
            pass
        print(f"[!] Timed out receiving file [{safe_name}] from [{name}] ({ip})")
    except OSError:
        try:
            conn.sendall(b"ERR|")
        except OSError:
            pass
        print(f"[!] Error receiving file [{safe_name}] from [{name}] ({ip})")
    finally:
        conn.close()
        if not completed and save_path and os.path.exists(save_path):
            try:
                os.remove(save_path)
            except OSError:
                pass


def handle_incoming_connection(conn):
    try:
        conn.settimeout(5)
        peer_ip = conn.getpeername()[0]
        my_endpoint = conn.getsockname()[:2]
        msg_type = get_header(conn)
        name = get_header(conn)
    except OSError:
        conn.close()
        return

    peer_key = (name, peer_ip)
    if msg_type == "HELLO" and name:
        conn.settimeout(None)
        # Đối phương đã kết nối tới cổng lắng nghe của mình.
        register_connection(peer_key, conn, my_endpoint)
        # Vẫn đọc trên socket này kể cả khi nó thua phân xử trùng lặp, để không sót tin nhắn.
        handle_connect(conn, peer_key)
    elif msg_type == "FILE" and name:
        filename = get_header(conn)
        size_str = get_header(conn)
        if filename and size_str and size_str.isdecimal():
            handle_receive_file(conn, peer_key, filename, int(size_str))
        else:
            conn.close()
    else:
        conn.close()


def tcp_accept_loop():
    while True:
        try:
            conn, _ = TCP_SOCKET.accept()
            threading.Thread(target=handle_incoming_connection, args=(conn,), daemon=True).start()
        except OSError:
            if TCP_SOCKET.fileno() == -1:
                break


def create_connection(user):
    """Kết nối tới peer và trả về socket chat được giữ lại cho peer đó."""
    conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        conn.settimeout(5)
        conn.connect((user["ip"], user["tcp_port"]))
        conn.settimeout(None)
        conn.sendall(f"HELLO|{MY_NAME}|".encode("utf-8"))
        peer_endpoint = conn.getpeername()[:2]
    except OSError:
        conn.close()
        raise

    peer_key = (user["name"], user["ip"])
    winner = register_connection(peer_key, conn, peer_endpoint)
    # Vẫn đọc trên socket này kể cả khi nó thua phân xử trùng lặp, để không sót tin nhắn.
    threading.Thread(target=handle_connect, args=(conn, peer_key), daemon=True).start()
    return winner


# Giao thức: FILE|SENDER|FILENAME|SIZE|<raw_bytes>
def send_file(peer_info, filepath, my_name):
    if not os.path.isfile(filepath):
        print("Cannot find file")
        return

    filename = os.path.basename(filepath).replace("|", "_")
    filesize = os.path.getsize(filepath)
    try:
        with open(filepath, "rb") as f, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as conn:
            conn.settimeout(FILE_TRANSFER_TIMEOUT)
            conn.connect((peer_info["ip"], peer_info["tcp_port"]))
            conn.sendall(f"FILE|{my_name}|{filename}|{filesize}|".encode("utf-8"))

            sent = 0
            next_percent = 10
            while True:
                chunk = f.read(CHUNK_SIZE)
                if not chunk:
                    break
                conn.sendall(chunk)
                sent += len(chunk)
                next_percent = report_progress(
                    f"Sending [{filename}] to [{peer_info['name']}]", sent, filesize, next_percent
                )

            ack = get_header(conn)
        if ack == "OK":
            print(f"[*] Sent file [{filename}] ({filesize} bytes) to [{peer_info['name']}]")
        else:
            print(f"[!] File [{filename}] transfer not confirmed by [{peer_info['name']}]")
    except socket.timeout:
        print(f"[!] Timed out sending file [{filename}] to [{peer_info['name']}]")
    except OSError as e:
        print(f"[!] Failed to send file [{filename}]: {e}")


# ==============================================================================
# 5. Lệnh CLI & Vòng lặp chính
# ==============================================================================
def get_online_peers():
    return list(peer_list.values())


def listing_user():
    with lock:
        online = get_online_peers()
        if not online:
            print("Nobody is online")
            return
        for idx, user in enumerate(online, start=1):
            print(f"[{idx}] {user['name']} ({user['ip']}) is {user['status']}")


def show_help():
    print(
        "Commands:\n"
        "  /list                        Show online users with number, name, IP and status\n"
        "  /chat <name|number|name@ip>  Open a chat with the selected user\n"
        "  <any text>                   Send a message to the current chat partner\n"
        "  /send <file>                 Send a file to the current chat partner\n"
        "  /leave                       Close the current chat\n"
        "  /status <online|away>        Change your status\n"
        "  /help                        Show all commands\n"
        "  /quit                        Exit the program"
    )


def handle_command(user_input):
    global MY_STATUS, cur_connect, cur_user

    parts = user_input.split(" ", 1)
    cmd = parts[0]
    arg = parts[1].strip() if len(parts) > 1 else ""

    if cmd == "/list":
        listing_user()

    elif cmd == "/status":
        if arg not in ("away", "online"):
            print("Invalid status")
        else:
            with lock:
                MY_STATUS = arg
            print(f"[*] Status changed to {arg}")
            try:
                broadcast_presence()
            except OSError:
                pass

    elif cmd == "/chat":
        if not arg:
            print("Usage: /chat <name|number|name@ip>")
            return

        target_peer = None
        peer_key = None
        with lock:
            if arg.isdigit():
                online = get_online_peers()
                idx = int(arg) - 1
                if not (0 <= idx < len(online)):
                    print(f"Invalid user number [{arg}]")
                    return
                peer_key = (online[idx]["name"], online[idx]["ip"])
            elif "@" in arg:
                name_part, ip_part = arg.split("@", 1)
                peer_key = (name_part.strip(), ip_part.strip())
            else:
                # Tìm cả những peer vẫn còn kết nối TCP dù gói UDP đã quá hạn.
                known = set(peer_list) | set(tcp_socket_list)
                matches = sorted(k for k in known if k[0] == arg)
                if len(matches) > 1:
                    print(f"Multiple users named [{arg}]. Use /chat <number> or /chat <name@ip>:")
                    for k in matches:
                        print(f"  - {k[0]}@{k[1]}")
                    return
                if not matches:
                    print(f"Can not find user [{arg}]")
                    return
                peer_key = matches[0]

            if peer_key in tcp_socket_list:
                cur_connect = tcp_socket_list[peer_key]
                cur_user = peer_key
            elif peer_key in peer_list:
                target_peer = dict(peer_list[peer_key])
            else:
                print(f"Can not find user [{arg}]")
                return

        if target_peer:
            try:
                create_connection(target_peer)
            except OSError as e:
                print(f"[!] Cannot connect to [{peer_key[0]}] ({peer_key[1]}): {e}")
                return
            with lock:
                # Lấy đúng socket mà register_connection đã chọn giữ cho peer này.
                live = tcp_socket_list.get(peer_key)
                if live is None:
                    print(f"[!] Cannot connect to [{peer_key[0]}] ({peer_key[1]}): connection closed")
                    return
                cur_connect = live
                cur_user = peer_key

        with lock:
            print(f"\n=========== Chat with {cur_user[0]} ({cur_user[1]}) ===========")
            # Hiển thị 20 tin gần nhất, hoặc nhiều hơn nếu có trên 20 tin chưa đọc để tránh mất tin.
            unread = unread_msg_list.get(cur_user, [])
            limit = max(20, len(unread))
            history = chat_history.get(cur_user, [])
            for line in history[-limit:]:
                print(line)
            unread.clear()

    elif cmd == "/leave":
        with lock:
            if not cur_connect:
                print("You are not in a chat.")
                return
            old_conn = cur_connect
            name, ip = cur_user
            if tcp_socket_list.get(cur_user) is cur_connect:
                tcp_socket_list.pop(cur_user, None)
            cur_connect = cur_user = None
        close_socket(old_conn, say_bye=True)
        print(f"[*] Left chat with [{name}] ({ip}).")

    elif cmd == "/send":
        filepath = arg.strip('"').strip("'")
        with lock:
            active_user = cur_user
            target_peer = None
            if active_user and active_user in peer_list:
                target_peer = dict(peer_list[active_user])

        if not active_user:
            print("Use /chat <name|number|name@ip> first.")
        elif not filepath or not os.path.isfile(filepath):
            print(f"Cannot find file [{filepath}]")
        elif not target_peer:
            print(f"[{active_user[0]}] ({active_user[1]}) is offline")
        else:
            threading.Thread(
                target=send_file,
                args=(target_peer, filepath, MY_NAME),
                daemon=True,
            ).start()

    elif cmd == "/help":
        show_help()

    elif cmd == "/quit":
        raise KeyboardInterrupt

    else:
        print("Invalid command. Type /help for commands.")


def handle_chat_input(user_input):
    global cur_connect, cur_user

    with lock:
        if not cur_connect:
            print("Use /chat <name|number|name@ip> first.")
            for (u_name, u_ip), msgs in unread_msg_list.items():
                if msgs:
                    print(f"[*] {len(msgs)} unread message from [{u_name}] ({u_ip})")
            return

        conn = cur_connect
        active_user = cur_user

    try:
        send_message(conn, user_input)
        with lock:
            chat_history.setdefault(active_user, []).append(f"[You] {user_input}")
    except OSError:
        with lock:
            if tcp_socket_list.get(active_user) is conn:
                tcp_socket_list.pop(active_user, None)
            if cur_connect is conn:
                cur_connect = cur_user = None
        conn.close()
        print(
            f"[!] Connection to [{active_user[0]}] ({active_user[1]}) lost.\n"
            "Returned to main prompt.\n"
            "Use /chat <name|number|name@ip> to chat again."
        )


def shutdown_all():
    with lock:
        conns = list(tcp_socket_list.values())
        tcp_socket_list.clear()
    # Gửi BYE và đóng từng socket ở ngoài lock.
    for s in conns:
        close_socket(s, say_bye=True)
    UDP_SOCKET.close()
    TCP_SOCKET.close()


def get_prompt():
    """Trả về dấu nhắc hiện tại để prompt_toolkit tự cập nhật khi vẽ lại màn hình."""
    with lock:
        return f"[You -> {cur_user[0]}] > " if cur_user else "> "


def main():
    for target in (udp_broadcast_loop, udp_listen_loop, tcp_accept_loop, status_check_loop):
        threading.Thread(target=target, daemon=True).start()

    print("===================== LAN Chat =====================")
    print(f"[*] Your username: {MY_NAME}")
    print(f"[*] Listening on TCP port {TCP_PORT}")
    print(f"[*] Broadcasting presence on UDP port {UDP_PORT}")
    print("====================================================")

    show_help()

    session = PromptSession()
    with patch_stdout():
        while True:
            try:
                user_input = session.prompt(get_prompt)
                if not user_input:
                    continue

                if user_input.startswith("/"):
                    handle_command(user_input)
                else:
                    handle_chat_input(user_input)

            except (KeyboardInterrupt, EOFError):
                print("Closing program")
                shutdown_all()
                break


if __name__ == "__main__":
    main()