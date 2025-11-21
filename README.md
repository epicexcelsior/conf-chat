# P2P Conference Chat

A serverless P2P conference chat application built with Python and Kademlia DHT.

## Architecture
Uses Kademlia protocol for the P2P architecture instead of OpenChord. Kademlia is a widely adopted Distributed Hash Table that allows for efficient O(log n) peer lookup and decentralized storage.

### What is it?
To ensure robustness and performance in a purely decentralized environment, the following simplifications were made to the original requirements:

1. Identity: Users claim a username on login. User discovery maps are `Name -> {IP, Port}`, stored via DHT.
2. Stateless P2P: Instead of friending users, peers can send messages to anyone if they know their username.
3. Offline messages: The DHT stores messages on the network itself so users can retrieve messages they received offline using an inbox key.
4. Conference rooms: Peers iterate through conference room node list and send messages to every member (client-side multicasting).

# How to Use
1. Initialize python `venv`, start it, then install dependencies:
```
    python -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
```
2. In the first terminal, run `python p2p_chat.py 8000`. This starts the first peer on port 8000. Login with `login <name>`.
3. Open another terminal and run `python p2p_chat.py 8001 --boot 8000`. This starts another peer on 8001 and bootstraps to the first node (8000).
4. Login and send messages with `send <recipient_name> <message>`.
5. Create conference rooms for broadcasting messages with `conf <room_name>`, add users to it with `add <room> <user>`, then broadcast messages with `csend <room> <msg>`.

## Commands
- login <username> : Register your username on the network.
- send <username> <message> : Send a private message.
- conf <room_name> : Create a local conference group.
- add <room_name> <username> : Add a user to the conference list.
- csend <room_name> <message> : Send a message to everyone in the conference.
