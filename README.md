# LAN Chat & File Sharing

## Installation

1. Ensure Python 3.8+ is installed.
2. Install dependencies:

```bash
pip install prompt_toolkit
```


## How to Run

```bash
python LAN_Chat.py <your_name>
```
*(Note: Display names cannot be empty, contain only digits, or include `|` / `@`.)*

Example (testing 2 instances on the same machine or across LAN):

```bash
# Terminal 1
python LAN_Chat.py Quan

# Terminal 2
python LAN_Chat.py Minh
```

## Commands

| Command | Description |
| :--- | :--- |
| `/list` | Show online users with number, name, IP, and status |
| `/chat <name\|number\|name@ip>` | Open a TCP chat with the selected user |
| `<any text>` | Send a message to the current chat partner |
| `/send <file>` | Send a file to the current chat partner |
| `/leave` | Send `BYE\|` and close the current chat |
| `/status <online\|away>` | Change your status and broadcast immediately via UDP |
| `/help` | Show all commands |
| `/quit` | Send `BYE\|` to active peers, close sockets, and exit |

## How to Test

1. Start two or more instances (`Quan`, `Minh`).
2. Wait ~3 seconds for UDP discovery, then run `/list` to verify peers appear.
3. Run `/chat Minh` (or `/chat 1`, `/chat Minh@<ip>`) on `Quan` and exchange messages in both directions.
4. While `Minh` is typing a partial message, send a message from `Quan` to verify the input line is preserved.
5. Run `/send path/to/file.pdf` to test file transfer, verify `10%..100%` progress and `OK|` confirmation, and check `downloads/` on the receiving side.
6. Test `/leave`, `/status away`, `/quit`, or closing one terminal abruptly to verify `BYE|`, disconnect handling, and 10-second offline timeout.

> **Windows Firewall Note:** Allow Python through Windows Defender Firewall on private/public networks so UDP broadcasts on port `9999` and TCP connections are not blocked.
