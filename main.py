import asyncio
from contextlib import asynccontextmanager
from os.path import join
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Dict, List
import database
import json
import uuid

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manages startup and shutdown lifecycle events."""
    await database.init_db()
    yield
    # flush all active rooms to the database
    for doc_id in list(manager.room_data.keys()):
        await manager.flush_to_db(doc_id)
    await database.close_db()

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

class ConnectionManager:
    def __init__(self) -> None:
        # stores active websocket connections grouped by doc_id
        self.active_rooms: Dict[int, Dict[WebSocket, dict]] = {}
        # in order list of of crdt items
        self.room_data: Dict[int, List[dict]] = {}
        # Debounce timer tasks per doc id
        self.db_save_tasks: Dict[int, asyncio.Task] = {}
        # tracks if in memory content has uncommitted edits
        self.is_dirty: Dict[int, bool] = {}
        # lock dictionary 
        self.db_locks = {}
        # init lock
        self.init_locks = {}
    
    def connect(self, doc_id: int, websocket: WebSocket, user_info: Dict, initial_crdt_state: List[dict]):
        if doc_id not in self.active_rooms:
            self.active_rooms[doc_id] = {}
            self.room_data[doc_id] = initial_crdt_state
            self.is_dirty[doc_id] = False
        self.active_rooms[doc_id][websocket] = user_info

    def get_init_lock(self, doc_id : int) -> asyncio.Lock:
        if doc_id not in self.init_locks:
            self.init_locks[doc_id] = asyncio.Lock()
        return self.init_locks[doc_id]

    @staticmethod
    def is_valid_op(data : dict) -> bool:
        if not isinstance(data,dict):
            return False
        op_type = data.get("type")
        if op_type in ["insert","delete"]:
            key = data.get("key")
            char = data.get("char", "") if op_type == "insert" else ""
            if key is None or not isinstance(key,(int,float,str)):
                return False
            if not isinstance(char,str):
                return False
            return True

        elif op_type == "cursor":
            pos = data.get("position")
            return isinstance(pos,int) and pos>=0
        return False

    async def disconnect(self, doc_id: int, websocket: WebSocket):
        if doc_id in self.active_rooms:
            if websocket in self.active_rooms[doc_id]:
                self.active_rooms[doc_id].pop(websocket, None)

            if not self.active_rooms[doc_id]: # when room becomes empty, flush pending edits and free memory
                del self.active_rooms[doc_id]

                # cancel pending timer and flush immediately
                if(
                    doc_id in self.db_save_tasks
                    and not self.db_save_tasks[doc_id].done()
                ):
                    self.db_save_tasks[doc_id].cancel()

                await self.flush_to_db(doc_id)
                # cleanup all memory related to this document since all the users are disconnected
                self.room_data.pop(doc_id, None)
                self.is_dirty.pop(doc_id, None)
                self.db_save_tasks.pop(doc_id, None)
            else:
                # if the room still has users, broadcast the updated presence list
                await self.broadcast_presence(doc_id)

    async def broadcast_op(self, doc_id: int, op_payload: dict, sender: WebSocket):
        """Broadcasts the current crdt operation to everyone (except self) in the room"""
        if doc_id in self.active_rooms:
            connections = list(self.active_rooms.get(doc_id,{}).keys())
            for connection in connections:
                if connection != sender:
                    try:
                        await connection.send_json(op_payload)
                    except Exception:
                        pass

    def apply_op(self, doc_id: int, op: dict):
        """Applies an operation to the in memory crdt list and keeps it sorted"""
        items = self.room_data.get(doc_id,[])
        op_type = op.get("type")
        key = op.get("key")

        if op_type == "insert":
            new_item = {
                "key" : key,
                "char" : op.get("char",""),
                "client_id" : op.get("client_id","")
            }
            
            # remove duplicates if key already exists
            cid = op.get("client_id","")
            items = [item for item in items if not (item["key"] == key and item["client_id"] == cid)]
            items.append(new_item)
            # deterministic sorting: sort by key, tie-break by client_id
            items.sort(key = lambda x: (x["key"], x["client_id"]))
            self.room_data[doc_id] = items
            self.is_dirty[doc_id] = True

        elif op_type == "delete":
            cid = op.get("client_id","")
            self.room_data[doc_id] = [item for item in items if not (item["key"] == key and item["client_id"] == cid)]
            self.is_dirty[doc_id] = True

    async def handle_op(self, doc_id: int, op: dict, sender: WebSocket):
        self.apply_op(doc_id, op)
        await self.broadcast_op(doc_id, op, sender)

        if doc_id in self.db_save_tasks and not self.db_save_tasks[doc_id].done():
            self.db_save_tasks[doc_id].cancel()

        self.db_save_tasks[doc_id] = asyncio.create_task(self.debounced_db_save(doc_id, delay=2.0))

    async def debounced_db_save(self, doc_id: int, delay: float = 2.0):
        """This function keeps scheduling a save at every keystroke, but if a new keystroke comes 
        in before that 2-second timer finishes, the old timer is cancelled and a new one takes its place. 
        This keeps happening indefinitely until a keystroke is followed by 2 full seconds of silence, 
        only then does the timer actually complete and trigger"""
        try:
            await asyncio.sleep(delay)
            await self.flush_to_db(doc_id)
        except asyncio.CancelledError:
            # timer has been reset by an upcoming update
            pass

    async def flush_to_db(self, doc_id: int):
        """Executes SQL updates if there are uncommitted edits"""
        if not self.is_dirty.get(doc_id,False):
            return
        if doc_id not in self.db_locks:
            self.db_locks[doc_id] = asyncio.Lock()
        async with self.db_locks[doc_id]:
            if not self.is_dirty.get(doc_id,False):
                return
            crdt_items = self.room_data.get(doc_id,[])
            content = "".join(item["char"] for item in crdt_items)

            try:
                await database.update_document(doc_id,content)
                self.is_dirty[doc_id] = False
                print(f"Successfully saved document {doc_id} to DB.")
            except Exception as e:
                self.is_dirty[doc_id] = True
                print(f"Error saving document {doc_id} to DB: {e}")


    async def broadcast_presence(self, doc_id: int):
        """Sends list of current users to everyone in the room."""
        if doc_id in self.active_rooms:
            active_users = list(self.active_rooms[doc_id].values())
            presence_payload = {
                "type" : "presence",
                "users" : active_users,
                "count" : len(active_users),
            }
            connections = list(self.active_rooms.get(doc_id,{}).keys())
            for connection in connections:
                try:
                    await connection.send_json(presence_payload)
                except Exception:
                    pass

                        
manager = ConnectionManager()


class DocumentCreateRequest(BaseModel):
    title: str
    content: str=''

@app.post("/documents",status_code=status.HTTP_201_CREATED)
async def create_doc_endpoint(payload: DocumentCreateRequest):
    document = await database.create_document(payload.title, payload.content)
    return document

@app.get("/documents/{doc_id}")
async def get_doc_endpoint(doc_id: int):
    # if inactive then fetch from DB
    document = await database.get_document(doc_id)
    if not document:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Document not found."
        )

    # return in memory if room is active, else from the DB
    if doc_id in manager.room_data:
        crdt_items = manager.room_data[doc_id]
        document["content"] = "".join(i["char"] for i in manager.room_data[doc_id])
    return document


COLORS = ["#FF5733", "#3366FF", "#2ECC71", "#9B59B6",
          "#F39C12", "#1ABC9C", "#E91E63", "#795548"]
def pick_color(doc_id : int):
    used = {u.get("color") for u in manager.active_rooms.get(doc_id,{}).values()}
    free = [c for c in COLORS if c not in used]
    return free[0] if free else COLORS[len(used) % len(COLORS)]

@app.websocket("/ws/{doc_id}")
async def websocket_document_endpoint(websocket:WebSocket, doc_id: int):
    await websocket.accept()
    # create a unique user indentity as soon as a connection is established.
    user_tag = uuid.uuid4().hex[:4]
    client_id = f"usr_{user_tag}"
    user_info = {"client_id" : client_id, "name" : f"User-{user_tag}", "color" : pick_color(doc_id)}

    # Load content from memory if room is active, otherwise fetch from DB
    async with manager.get_init_lock(doc_id):
        if doc_id in manager.room_data:
            current_crdt_state = manager.room_data[doc_id]
        else:
            document = await database.get_document(doc_id)
            if not document:
                await websocket.close(code=4004, reason="Document Not Found.")
                return
            raw_text = document["content"]
            current_crdt_state = [
                {"key" : float(i+1), "char" : char, "client_id": "system"}
                for i, char in enumerate(raw_text)
            ]
        # register connection in room manager while holding the lock
        manager.connect(doc_id, websocket, user_info, current_crdt_state)

    try:
    # send initial document state
        await websocket.send_json({"type" : "init", 
                                "crdt_state" : current_crdt_state, 
                                "client_id": client_id})

        # broadcast presence to everyone in the room
        await manager.broadcast_presence(doc_id)

        while True:
            raw = await websocket.receive_text()
            try:
                data = json.loads(raw)
            except ValueError:
                continue

            if not manager.is_valid_op(data):
                print(f"Skipping Invalid Message from {client_id}: {data}")
                continue

            op_type = data.get("type")

            # if the client sends an update message.
            if data.get("type") in ["insert", "delete"]:
                if data["type"] == "insert":
                    data["client_id"] = client_id
                await manager.handle_op(doc_id=doc_id, op=data, sender=websocket)

            # handling cursor movement Broadcasts
            elif op_type == "cursor":
                cursor_payload = {
                    "type" : "cursor",
                    "client_id" : client_id,
                    "position" : data.get("position")
                }
                await manager.broadcast_op(
                    op_payload=cursor_payload,
                    doc_id=doc_id,
                    sender=websocket
                )

    except WebSocketDisconnect:
        pass
    except Exception as e:
        print(f"WebSocket Error for client {client_id} : {e}")
    finally:
        await manager.disconnect(doc_id,websocket)

