import asyncio
import logging
import sys
import argparse
import json
import time
from kademlia.network import Server as KademliaServer
from aioconsole import ainput

# Hide Kademlia (DHT) logs
handler = logging.StreamHandler()
formatter = logging.Formatter('%(asctime)s - %(message)s')
handler.setFormatter(formatter)
log = logging.getLogger('kademlia')
log.addHandler(handler)
log.setLevel(logging.CRITICAL)

class P2PChat:
    def __init__(self, port, bootstrap_port=None):
        self.username = None
        self.port = port
        self.ip = "127.0.0.1" # local
        self.bootstrap_port = bootstrap_port
        self.dht = KademliaServer()
        self.conference_rooms = {} 

    async def start(self):
        # 1. Start DHT Server (UDP)
        await self.dht.listen(self.port)
        
        # 2. Bootstrap if not the first node
        if self.bootstrap_port:
            print(f"[*] Bootstrapping to 127.0.0.1:{self.bootstrap_port}...")
            try:
                await self.dht.bootstrap([("127.0.0.1", int(self.bootstrap_port))])
                print("[+] Joined the network.")
            except Exception as e:
                print(f"[-] Failed to bootstrap: {e}")
        else:
            print("[*] Started as Bootstrap Node.")

        # 3. Start TCP Message Listener
        server = await asyncio.start_server(self.handle_tcp_message, self.ip, self.port)
        print(f"[*] Listening for messages on {self.ip}:{self.port}")

        # 4. Start Background Tasks
        asyncio.create_task(server.serve_forever())
        asyncio.create_task(self.republish_loop()) # Keep user visible to new nodes!
        asyncio.create_task(self.inbox_loop()) # Loop over new messages
        
        # 5. UI Loop
        await self.ui_loop()

    async def register(self, username):
        self.username = username
        await self.publish_identity()
        print(f"[+] Registered as '{username}'.")

    async def publish_identity(self):
        if self.username:
            # Publish this IP/Port to the DHT
            user_data = json.dumps({"ip": self.ip, "port": self.port})
            await self.dht.set(self.username, user_data)

    async def republish_loop(self):
        # Broadcast presence for other nodes to find this node
        while True:
            if self.username:
                await self.publish_identity()
            await asyncio.sleep(15) # Announce every 15 seconds

    async def inbox_loop(self):
        # Check for offline messages
        while True:
            if self.username:
                await self.check_offline_messages(silent=True)
            await asyncio.sleep(10)

    async def check_offline_messages(self, silent=False):
        if not self.username: return
        inbox_key = f"{self.username}:inbox"
        messages = await self.dht.get(inbox_key)
        
        if messages:
            msg_list = json.loads(messages)
            if msg_list:
                if not silent: print(f"\n[!] You have {len(msg_list)} offline messages:")
                
                # If silent (background loop), only print if we have new stuff
                for msg in msg_list:
                    print(f"\n[Inbox] {msg}")
                    print(f"{self.username} > ", end="", flush=True)

                # Clear inbox after reading
                await self.dht.set(inbox_key, json.dumps([]))

    async def handle_tcp_message(self, reader, writer):
        data = await reader.read(1024)
        message = data.decode()
        print(f"\n[Direct] {message}")
        print(f"{self.username} > ", end="", flush=True)
        writer.close()

    async def send_message(self, target_user, msg_content, is_conf=False):
        if not self.username:
            print("[-] You must login first.")
            return

        # 1. Try to find user in DHT
        data = await self.dht.get(target_user)
        full_msg = f"{self.username}: {msg_content}"

        if data:
            # USER FOUND: Try Direct TCP
            try:
                target_info = json.loads(data)
                reader, writer = await asyncio.open_connection(target_info['ip'], target_info['port'])
                writer.write(full_msg.encode())
                await writer.drain()
                writer.close()
                if not is_conf: print(f"[+] Sent to {target_user} (Online)")
                return
            except Exception as e:
                # TCP failed (maybe they crashed but DHT entry still exists)
                if not is_conf: print(f"[-] Connection failed ({e}). Sending to offline inbox...")

        # USER NOT FOUND or TCP FAILED: Store in DHT
        if not is_conf: 
            if not data: print(f"[*] {target_user} not found in DHT. Sending to inbox...")
            
            inbox_key = f"{target_user}:inbox"
            # Get existing inbox
            current_inbox = await self.dht.get(inbox_key)
            inbox_list = json.loads(current_inbox) if current_inbox else []
            inbox_list.append(f"(Offline) {full_msg}")
            await self.dht.set(inbox_key, json.dumps(inbox_list))
            print("[+] Message saved remotely.")

    async def start_conference(self, room_name):
        self.conference_rooms[room_name] = []
        print(f"[+] Conference '{room_name}' created. Use 'add {room_name} <user>' to invite.")

    async def add_to_conf(self, room_name, user):
        if room_name in self.conference_rooms:
            self.conference_rooms[room_name].append(user)
            print(f"[+] Added {user} to {room_name}")
        else:
            print("[-] Room does not exist.")

    async def send_conf(self, room_name, msg):
        if room_name not in self.conference_rooms:
            print("[-] Room not found.")
            return
        
        print(f"[*] Multicasting to room {room_name}...")
        for user in self.conference_rooms[room_name]:
            if user != self.username:
                await self.send_message(user, f"[{room_name}] {msg}", is_conf=True)

    async def ui_loop(self):
        print("\nP2P Chat System")
        print("CMDS: login <name>, send <name> <msg>, conf <name>, add <room> <user>, csend <room> <msg>, quit")
        
        while True:
            try:
                inp = await ainput(f"{self.username or 'Guest'} > ")
                parts = inp.split(" ")
                cmd = parts[0].lower()

                if cmd == "login" and len(parts) > 1:
                    await self.register(parts[1])
                elif cmd == "send" and len(parts) > 2:
                    target = parts[1]
                    msg = " ".join(parts[2:])
                    await self.send_message(target, msg)
                elif cmd == "conf" and len(parts) > 1:
                    await self.start_conference(parts[1])
                elif cmd == "add" and len(parts) > 2:
                    await self.add_to_conf(parts[1], parts[2])
                elif cmd == "csend" and len(parts) > 2:
                    await self.send_conf(parts[1], " ".join(parts[2:]))
                elif cmd == "quit":
                    sys.exit()
            except Exception as e:
                print(f"Error: {e}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("port", type=int, help="Port for this node (UDP and TCP)")
    parser.add_argument("--boot", type=int, help="Port of a known node to join", default=None)
    args = parser.parse_args()

    chat = P2PChat(args.port, args.boot)
    asyncio.run(chat.start())
