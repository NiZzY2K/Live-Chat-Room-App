import asyncio
import websockets
import logging
import json
from pathlib import Path
import aiofiles

# --- Basic Setup ---
logging.basicConfig(level=logging.INFO)
LOG_DIR = Path("chat_logs")
LOG_DIR.mkdir(exist_ok=True)

# --- Server State ---
# We store websocket objects and map them to user info
# This is more robust than separate sets for usernames and rooms.
CLIENTS = {} # {websocket: {"username": str, "room": str}}

def get_log_file(room_name):
    safe_name = "".join(c for c in room_name if c.isalnum() or c in ('-', '_')).rstrip()
    return LOG_DIR / f"{safe_name}.txt"

async def log_message(room, username, msg_type, content):
    log_file = get_log_file(room)
    log_entry = f"[{username}] sent an image\n" if msg_type == "image" else f"[{username}] {content}\n"
    async with aiofiles.open(log_file, "a", encoding="utf-8") as f:
        await f.write(log_entry)

async def get_history(room):
    log_file = get_log_file(room)
    if not log_file.exists():
        return []
    async with aiofiles.open(log_file, "r", encoding="utf-8") as f:
        lines = await f.readlines()
    return lines[-5:]

def get_presence_data():
    """Builds the presence data from the single CLIENTS dictionary."""
    rooms = {}
    users = []
    for ws, info in CLIENTS.items():
        if "username" in info:
            users.append(info["username"])
            room_name = info["room"]
            if room_name not in rooms:
                rooms[room_name] = []
            rooms[room_name].append(info["username"])
    return {"type": "presence_update", "data": {"rooms": list(rooms.keys()), "users": sorted(list(set(users)))}}

async def broadcast_presence():
    """Sends the latest presence data to all connected clients."""
    if not CLIENTS:
        return
    message = json.dumps(get_presence_data())
    # asyncio.gather is a safe way to send to many clients at once
    await asyncio.gather(*(ws.send(message) for ws in CLIENTS), return_exceptions=True)

async def broadcast_message(room, message_json):
    """Sends a message to all clients in a specific room."""
    clients_in_room = [ws for ws, info in CLIENTS.items() if info.get("room") == room]
    await asyncio.gather(*(ws.send(message_json) for ws in clients_in_room), return_exceptions=True)

async def handle_client(websocket):
    """Main handler for a single client connection."""
    CLIENTS[websocket] = {}  # Initially store the connection without user info
    await broadcast_presence()

    try:
        async for message in websocket:
            data = json.loads(message)
            msg_type = data.get("type")

            if msg_type == "register":
                username = data.get("username")
                room = data.get("room")
                
                # Check for uniqueness
                current_usernames = {info["username"] for info in CLIENTS.values() if "username" in info}
                if username in current_usernames:
                    await websocket.send(json.dumps({"type": "error", "message": "Username is already taken."}))
                    continue # Keep connection open for another try

                # Store user info
                CLIENTS[websocket] = {"username": username, "room": room}
                
                await websocket.send(json.dumps({"type": "register_ok", "message": f"Welcome to room '{room}'!"}))
                
                # Send history
                history = await get_history(room)
                if history:
                    history_msg = "".join(history)
                    await websocket.send(json.dumps({"type": "message", "username": "History", "message": f"\n--- Last 5 Messages ---\n{history_msg}"}))
                
                # Announce join and update presence
                announcement = json.dumps({"type": "message", "username": "System", "message": f"'{username}' has joined."})
                await broadcast_message(room, announcement)
                await broadcast_presence()

            elif msg_type in ["message", "image"] and "username" in CLIENTS.get(websocket, {}):
                # Handle chat/image messages
                user_info = CLIENTS[websocket]
                username = user_info["username"]
                room = user_info["room"]
                
                # Create the message to broadcast
                broadcast_data = json.dumps({"type": "chat", "subtype": msg_type, "username": username, "message": data["message"]})
                await broadcast_message(room, broadcast_data)
                await log_message(room, username, msg_type, data["message"])

    except websockets.exceptions.ConnectionClosedError:
        logging.info("Connection closed.")
    finally:
        # Cleanup logic
        if websocket in CLIENTS and "username" in CLIENTS[websocket]:
            user_info = CLIENTS[websocket]
            username = user_info["username"]
            room = user_info["room"]
            
            # Announce departure
            announcement = json.dumps({"type": "message", "username": "System", "message": f"'{username}' has left."})
            await broadcast_message(room, announcement)

        del CLIENTS[websocket]
        await broadcast_presence()

async def main():
    async with websockets.serve(handle_client, "localhost", 2024, max_size=5 * 1024 * 1024):
        logging.info("Server started on ws://localhost:2024")
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())