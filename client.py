import asyncio
import websockets
import aioconsole
import json

async def receive_messages(websocket):
    """Listens for incoming messages from the server and prints them."""
    try:
        async for message in websocket:
            data = json.loads(message)
            # Handle different message types from the server
            if data['type'] == 'message':
                print(f"\n<{data['username']}>: {data['message']}")
            elif data['type'] == 'error':
                print(f"\n[SERVER ERROR]: {data['message']}")
            elif data['type'] == 'register_ok':
                print(f"\n[SYSTEM]: {data['message']}")

    except websockets.exceptions.ConnectionClosed:
        print("\nConnection to the server was lost.")

async def send_messages(websocket):
    """Prompts the user for input and sends it to the server."""
    while True:
        message_text = await aioconsole.ainput("Enter your message: ")
        # Package the chat message in the JSON format the server expects
        message = json.dumps({
            "type": "message",
            "message": message_text
        })
        await websocket.send(message)

async def main():
    """The main function to connect to the server and manage tasks."""
    uri = "ws://localhost:2024"
    
    try:
        async with websockets.connect(uri) as websocket:
            # Get user details and register with the server
            username = await aioconsole.ainput("Enter your username: ")
            room = await aioconsole.ainput("Enter the room name to join: ")
            
            # Send registration message
            registration_data = json.dumps({
                "type": "register",
                "username": username,
                "room": room
            })
            await websocket.send(registration_data)
            
            # Start the two main tasks for sending and receiving chat messages
            receive_task = asyncio.create_task(receive_messages(websocket))
            send_task = asyncio.create_task(send_messages(websocket))
            
            await asyncio.gather(receive_task, send_task)
            
    except ConnectionRefusedError:
        print("Connection failed. Is the server running?")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    asyncio.run(main())