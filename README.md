# wa-bridge

The local WhatsApp bridge and MCP server used by [wa-desk](https://github.com/rishindra2005/wa-desk).

- **`whatsapp-bridge/`**: a Go service built on [whatsmeow](https://github.com/tulir/whatsmeow). It links to
  your WhatsApp account as a companion device, keeps a local SQLite history of your chats and media, and serves
  a token-protected REST API on `127.0.0.1:8080`.
- **`whatsapp-mcp-server/`**: a Python [Model Context Protocol](https://modelcontextprotocol.io) server that lets
  MCP clients (AI assistants and editors) search, read and send WhatsApp messages through the bridge.

wa-desk bundles the bridge binary in its Linux and Windows releases and starts it for you. You only need this
repository directly to build the bridge yourself or to run the MCP server.

## Build and run the bridge

Requires Go 1.26+ and a C compiler (the SQLite driver uses cgo; on Windows use MinGW-w64).

```bash
cd whatsapp-bridge
go build -o whatsapp-bridge .
./whatsapp-bridge            # first start prints a QR code: WhatsApp → Linked devices → Link a device
```

All data lives in `store/` under the working directory:

| Path | Contents |
|---|---|
| `store/whatsapp.db` | the linked-device session (anyone who can read it can use your account) |
| `store/messages.db` | chats, messages, receipts, calls, chat state |
| `store/<chat>/` | downloaded media |
| `store/.bridge-token` | bearer token for the REST API (owner-only permissions) |

Useful environment variables: `WHATSAPP_BRIDGE_PORT` (default 8080), `WEBHOOK_ENABLED` (set `false` if nothing
receives webhooks), `WHATSAPP_DEVICE_NAME` (label in Linked devices), `WHATSAPP_AUTO_DOWNLOAD_MEDIA`.
`--full-history-pair` asks the phone for full history on a fresh link.

The REST API, including the endpoints wa-desk adds (receipts, chat metadata, profiles, avatars, calls,
archive/pin/mute), is documented in wa-desk's
[`docs/BRIDGE_API.md`](https://github.com/rishindra2005/wa-desk/blob/main/docs/BRIDGE_API.md).

## Run the MCP server

Requires Python 3.11+ and [uv](https://docs.astral.sh/uv/). Point any MCP client at:

```json
{
  "command": "uv",
  "args": ["--directory", "/path/to/wa-bridge/whatsapp-mcp-server", "run", "main.py"],
  "env": {
    "WHATSAPP_DB_PATH": "/path/to/store/messages.db",
    "WHATSMEOW_DB_PATH": "/path/to/store/whatsapp.db"
  }
}
```

## Credits and license

MIT. Based on [lharries/whatsapp-mcp](https://github.com/lharries/whatsapp-mcp) by Luke Harries and its fork
[verygoodplugins/whatsapp-mcp](https://github.com/verygoodplugins/whatsapp-mcp) by Very Good Plugins, with
wa-desk additions. See [`LICENSE`](LICENSE).

This is an unofficial client, not affiliated with WhatsApp or Meta. Using it may violate WhatsApp's Terms of
Service.
