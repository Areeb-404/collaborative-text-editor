Collaborative Real-Time Text Editor

A multi-user plain-text editor where several people can edit the same document at the same time and see each other's changes, cursors, and presence live. Built with FastAPI, WebSockets, PostgreSQL (asyncpg), and a dependency-free vanilla JS frontend.

The sync model is CRDT-inspired: every character is an individually addressable item with a unique identity and a position key, rather than being edited by index. This project is a learning build, so the design notes and known limitations are written out explicitly.

Features
Live multi-user editing with per-document rooms over WebSockets
Presence: see who is connected, each with an assigned colour and name
Remote cursor positions, shifted correctly as other people's edits arrive
Persistence in PostgreSQL, with debounced autosave (2s after the last edit)
Safe flushing: unsaved edits are written when the last user leaves a room and on server shutdown
Automatic client reconnect with exponential backoff (capped at 10s)
Server-assigned client identities, so a client cannot insert characters under someone else's ID
Input validation on every incoming WebSocket message; malformed messages are ignored
Simple REST API for creating and fetching documents
Tech stack
Layer	Choice
Backend	Python 3.12+, FastAPI, WebSockets
Database	PostgreSQL via asyncpg (connection pool)
Frontend	Single index.html, vanilla JavaScript
Tooling	uv for dependencies
Getting started
Prerequisites
Python 3.12 or 3.13
uv
A running PostgreSQL instance
Setup
bash
# 1. Create the database
createdb collab_db

# 2. Configure the connection (optional; this is the default)
echo 'DATABASE_URL=postgresql://postgres:postgres@localhost:5432/collab_db' > .env

# 3. Install dependencies and run
uv sync
uv run fastapi dev main.py

The documents table is created automatically on startup.

Try it
bash
# Create a document (returns its id)
curl -X POST http://localhost:8000/documents \
  -H "Content-Type: application/json" \
  -d '{"title": "My first doc", "content": "Hello"}'

Then open index.html in two browser windows, enter the document ID, and click Connect to Room. Type in one window and watch it appear in the other.

API
Method	Path	Description
POST	/documents	Create a document (title, optional content)
GET	/documents/{id}	Fetch a document; returns live in-memory content if the room is active
WS	/ws/{id}	Join a document's room (closes with code 4004 if the document doesn't exist)
WebSocket messages

Client to server:

json
{"type": "insert", "key": 1.5, "char": "a"}
{"type": "delete", "key": 1.5, "client_id": "usr_ab12"}
{"type": "cursor", "position": 4}

Server to client: init (full state plus your assigned client_id), insert, delete, cursor, presence.

How it works

Data model. A document is an ordered list of items: {key, char, client_id}. The order is defined by sorting on (key, client_id). Because position comes from the item's own key and not from an index into the text, two people editing different parts of the document at the same time don't invalidate each other's operations.

Generating positions. To insert between two neighbours, the client picks a key between their keys (e.g. between 1 and 2 it uses 1.5). Typing at the start or end uses first - 1 or last + 1.

Detecting edits. The browser's <textarea> only reports "the value changed". On each input event the client diffs the old and new text by finding the common prefix and suffix, which isolates the single changed region. That region becomes a set of delete operations plus insert operations.

Idempotent operations. Inserts and deletes are identified by (key, client_id). Re-applying an insert that already exists is a no-op, and deleting something missing is a no-op, so duplicate delivery is harmless.

Server role. The server validates each operation, stamps the sender's client_id on inserts, applies it to the room's in-memory list, broadcasts it to the other clients, and schedules a debounced save. When the first user joins a room, content is loaded from PostgreSQL; when the last leaves, it is flushed and the room is freed.

Concurrency control. A per-document asyncio.Lock serialises room initialisation, and another serialises database flushes, so concurrent joins or overlapping saves don't corrupt state.

Known limitations

This is a learning project, and these are the trade-offs and open issues I know about:

Not a full CRDT. It is a fractional-index sequence with a central server relaying operations. It does not have tombstones or a formal convergence proof, and it relies on the server rather than peer-to-peer merging.
Float keys have finite precision. Repeatedly inserting between the same two neighbours halves the gap each time, and after roughly 50 nested inserts the keys collapse to the same float. The fix is string-based fractional indexing (or Logoot-style position paths).
Concurrent inserts at the same spot can interleave. Two users typing at the same position generate the same keys, so their characters can mix together ("hxeyllo").
Room teardown race. If a user joins in the brief window while the last user's disconnect is flushing to the database, the new user can end up in a room with no data. The fix is to run teardown under the same per-document lock as initialisation.
Single process only. Room state lives in memory, so running multiple server workers would split rooms. Scaling out needs something like Redis pub/sub.
No authentication or authorisation. Anyone with a document ID can join and edit. CORS is wide open.
Plain text only, with no formatting, undo/redo, or version history.
Performance is tuned for small documents. Every operation re-sorts the full item list, and pasted text is sent one message per character.
Autosave is debounced, so during uninterrupted typing the database isn't updated until you pause or disconnect. A server crash can lose up to that window.
No document list or creation UI. Documents are created via the REST API.
No automated tests yet.
Possible next steps
String-based fractional indexing to fix the precision issue
A pytest suite: operation validation, convergence under reordered operations, WebSocket integration tests with a fake database, flush-on-disconnect
Redis pub/sub for multi-worker scaling
Batching operations for paste and delete-range
Auth and per-document permissions
Tombstones and a stronger CRDT (RGA or Yjs-style) for true offline/peer merging
What I learned
How position-based sequence models differ from index-based editing, and why plain operational transform and CRDTs exist at all
Managing shared mutable state safely in asyncio: locks, debouncing, cleanup on disconnect
WebSocket lifecycle handling: reconnects, close codes, validating untrusted input
Why floating-point numbers are a fragile choice for ordering keys

## Development notes
This is a learning project. I used AI assistants extensively for design discussion,
code review, and debugging, and I worked through the resulting code to understand
how each part works. The known limitations above come from that review process.

License
See LICENSE.
