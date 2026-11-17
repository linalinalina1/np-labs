#!/usr/bin/env python3
"""LAN UDP multicast chat: discovery/general traffic on shared port, private on a unique port."""
import argparse
import base64
from collections import deque
from datetime import datetime
import json
import logging
import os
import secrets
import socket
import struct
import threading
import time
import uuid

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import hashlib

GROUP = '239.255.42.99'
VERSION = 1
MAX_TEXT = 500
MAX_PACKET = 4096
HEARTBEAT = 5
TIMEOUT = 15
KINDS = {'join', 'hello', 'heartbeat', 'leave', 'general', 'private', 'conflict'}


def make_key(passphrase, port):
    # Stable, public, domain-separated salt. Every participant must use same port and passphrase.
    salt = f'LanChat-v1-port-{port}'.encode('utf-8')
    return hashlib.pbkdf2_hmac('sha256', passphrase.encode('utf-8'), salt, 210_000, dklen=32)


def is_name(s):
    return isinstance(s, str) and 1 <= len(s) <= 32 and all(c in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-' for c in s)


class LANChat:
    def __init__(self, name, port, passphrase):
        self.name, self.port = name, port
        self.id = uuid.uuid4().hex
        self.key = make_key(passphrase, port)
        self.cipher = AESGCM(self.key)
        self.peers = {}  # peer ID -> {name, ip, private_port, seen}
        self.lock = threading.RLock()
        self.print_lock = threading.Lock()
        self.running = threading.Event()
        self.running.set()
        self.conflict = threading.Event()
        self.joined = False
        self.seen_ids = set()
        self.seen_order = deque()
        os.makedirs('logs', exist_ok=True)
        logging.basicConfig(filename=f'logs/{name}-{self.id[:8]}.log', level=logging.INFO,
                            format='%(asctime)s %(message)s', encoding='utf-8')

        self.shared = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.shared.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, 'SO_REUSEPORT'):
            try:
                self.shared.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        self.shared.bind(('0.0.0.0', port))
        membership = struct.pack('4s4s', socket.inet_aton(GROUP), socket.inet_aton('0.0.0.0'))
        self.shared.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
        self.shared.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        self.shared.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        self.shared.settimeout(0.5)

        # Each instance gets a distinct unicast endpoint, even on the same host.
        self.direct = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.direct.bind(('0.0.0.0', 0))
        self.direct.settimeout(0.5)
        self.direct_port = self.direct.getsockname()[1]
        self.threads = []

    def say(self, line):
        with self.print_lock:
            print(line, flush=True)

    def record(self, action, addr, kind, size, reason=''):
        logging.info('action=%s endpoint=%s:%s kind=%s bytes=%d %s',
                     action, addr[0], addr[1], kind, size, reason)

    def packet(self, kind, **values):
        return {'v': VERSION, 'kind': kind, 'id': self.id, 'name': self.name,
                'private_port': self.direct_port, 'mid': uuid.uuid4().hex, **values}

    def send(self, sock, obj, addr):
        data = json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        if len(data) > MAX_PACKET:
            raise ValueError('encoded datagram exceeds size limit')
        sent = sock.sendto(data, addr)
        self.record('SEND', addr, obj['kind'], sent)

    def announce(self, kind):
        self.send(self.shared, self.packet(kind), (GROUP, self.port))

    def validate(self, data):
        if len(data) > MAX_PACKET:
            raise ValueError('oversized packet')
        obj = json.loads(data.decode('utf-8'))
        if not isinstance(obj, dict) or obj.get('v') != VERSION or obj.get('kind') not in KINDS:
            raise ValueError('unknown protocol or kind')
        if not isinstance(obj.get('id'), str) or len(obj['id']) != 32 or not all(c in '0123456789abcdefABCDEF' for c in obj['id']):
            raise ValueError('invalid peer id')
        if not is_name(obj.get('name')) or not isinstance(obj.get('mid'), str) or len(obj['mid']) != 32 or not all(c in '0123456789abcdefABCDEF' for c in obj['mid']):
            raise ValueError('invalid identity or message id')
        port = obj.get('private_port')
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError('invalid private port')
        kind = obj['kind']
        if kind == 'general' and (not isinstance(obj.get('text'), str) or not 1 <= len(obj['text']) <= MAX_TEXT):
            raise ValueError('invalid general text')
        if kind == 'private':
            if not isinstance(obj.get('to'), str) or len(obj['to']) != 32:
                raise ValueError('invalid destination id')
            for field in ('nonce', 'cipher'):
                if not isinstance(obj.get(field), str) or len(obj[field]) > 2000:
                    raise ValueError('invalid encrypted field')
        if kind == 'conflict' and (not isinstance(obj.get('to'), str) or len(obj['to']) != 32):
            raise ValueError('invalid conflict target')
        return obj

    def receive_loop(self, sock, is_direct):
        while self.running.is_set():
            try:
                data, addr = sock.recvfrom(MAX_PACKET + 1)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                obj = self.validate(data)
                kind = obj['kind']
                # Private datagrams must only arrive on the per-instance unicast socket.
                if is_direct and kind not in ('private', 'hello', 'conflict'):
                    raise ValueError('wrong socket for message kind')
                if not is_direct and kind in ('private', 'hello', 'conflict'):
                    raise ValueError('wrong socket for message kind')
                self.record('RECV', addr, kind, len(data))
                self.handle(obj, addr)
            except (ValueError, TypeError, KeyError, UnicodeError, OverflowError) as ex:
                self.record('DROP', addr, 'invalid', len(data), str(ex))
            except Exception as ex:
                self.record('DROP', addr, 'error', len(data), repr(ex))

    def remember(self, obj):
        mid = (obj['id'], obj['mid'])
        if mid in self.seen_ids:
            return False
        self.seen_ids.add(mid)
        self.seen_order.append(mid)
        if len(self.seen_order) > 2048:
            self.seen_ids.discard(self.seen_order.popleft())
        return True

    def handle(self, obj, addr):
        kind, pid, name = obj['kind'], obj['id'], obj['name']
        if pid == self.id:
            return  # self multicast echo; local send already printed exactly once
        if not self.remember(obj):
            return
        if kind == 'conflict':
            # Accept an addressed refusal only while attempting to join.
            if not self.joined and obj.get('to') == self.id and name == self.name:
                self.conflict.set()
            return
        if name == self.name:
            # An established peer owns the name. For two concurrent joiners,
            # the lexicographically smaller ID wins.
            if not self.joined and pid < self.id:
                self.conflict.set()
            else:
                self.send(self.direct, self.packet('conflict', to=pid), (addr[0], obj['private_port']))
            return
        now = time.monotonic()
        with self.lock:
            old = self.peers.get(pid)
            # If a name is already bound to a different peer, don't allow name hijacking.
            collision = next((p for k, p in self.peers.items() if k != pid and p['name'] == name), None)
            if collision is not None and kind != 'leave':
                return
            if kind == 'leave':
                if self.peers.pop(pid, None):
                    self.say(f'* {name} left the chat')
                return
            self.peers[pid] = {'name': name, 'ip': addr[0], 'private_port': obj['private_port'], 'seen': now}
        if old is None:
            self.say(f'* {name} joined the chat')
        if kind == 'join':
            self.send(self.direct, self.packet('hello'), (addr[0], obj['private_port']))
        if kind == 'general':
            self.say(f'[general] {name}: {obj["text"]}')
        elif kind == 'private':
            try:
                nonce = base64.b64decode(obj['nonce'], validate=True)
                ciphertext = base64.b64decode(obj['cipher'], validate=True)
                if len(nonce) != 12 or len(ciphertext) > 3000:
                    raise ValueError('invalid nonce or ciphertext length')
                # Authenticated associated data binds sender, receiver and message ID.
                aad = f'{pid}|{self.id}|{obj["mid"]}'.encode('utf-8')
                text = self.cipher.decrypt(nonce, ciphertext, aad).decode('utf-8')
                if not 1 <= len(text) <= MAX_TEXT:
                    raise ValueError('invalid decrypted text length')
                self.say(f'[private] {name}: {text}')
            except Exception as exc:
                self.record('DROP', addr, 'private', 0, f'authentication/decode failure: {type(exc).__name__}')

    def maintenance(self):
        next_beat = time.monotonic() + HEARTBEAT
        while self.running.is_set():
            time.sleep(0.3)
            now = time.monotonic()
            if now >= next_beat:
                try:
                    self.announce('heartbeat')
                except OSError:
                    pass
                next_beat = now + HEARTBEAT
            with self.lock:
                expired = [pid for pid, info in self.peers.items() if now - info['seen'] >= TIMEOUT]
                for pid in expired:
                    info = self.peers.pop(pid)
                    self.say(f'* {info["name"]} left the chat (timeout)')

    def start(self):
        for sock, direct in ((self.shared, False), (self.direct, True)):
            t = threading.Thread(target=self.receive_loop, args=(sock, direct), daemon=True)
            t.start()
            self.threads.append(t)
        self.announce('join')
        # Give existing peers enough time to report name collisions before accepting input.
        time.sleep(1.0)
        if self.conflict.is_set():
            self.say(f'ERROR: name {self.name!r} is already in use; not joining.')
            self.stop(announce=False)
            return False
        t = threading.Thread(target=self.maintenance, daemon=True)
        t.start()
        self.threads.append(t)
        self.joined = True
        self.say(f'Joined as {self.name}; chat port {self.port}, private port {self.direct_port}.')
        self.say('Commands: /msg NAME TEXT, /users, /quit. Other text goes to the general channel.')
        return True

    def users(self):
        with self.lock:
            entries = sorted(self.peers.values(), key=lambda p: p['name'].lower())
        self.say(f'Online ({len(entries) + 1} including you):')
        self.say(f'  {self.name} (you) private UDP *:{self.direct_port}')
        for item in entries:
            self.say(f'  {item["name"]} {item["ip"]}:{item["private_port"]}')

    def general(self, text):
        if not 1 <= len(text) <= MAX_TEXT:
            self.say('ERROR: message must contain 1 to 500 characters.')
            return
        self.announce_text(text)
        self.say(f'[general] {self.name}: {text}')

    def announce_text(self, text):
        self.send(self.shared, self.packet('general', text=text), (GROUP, self.port))

    def private(self, name, text):
        if not 1 <= len(text) <= MAX_TEXT:
            self.say('ERROR: private message must contain 1 to 500 characters.')
            return
        with self.lock:
            dest = next((dict(p, id=pid) for pid, p in self.peers.items() if p['name'] == name), None)
        if dest is None:
            self.say(f'ERROR: {name} is not online.')
            return
        obj = self.packet('private', to=dest['id'])
        nonce = secrets.token_bytes(12)
        aad = f'{self.id}|{dest["id"]}|{obj["mid"]}'.encode('utf-8')
        obj['nonce'] = base64.b64encode(nonce).decode('ascii')
        obj['cipher'] = base64.b64encode(self.cipher.encrypt(nonce, text.encode('utf-8'), aad)).decode('ascii')
        self.send(self.direct, obj, (dest['ip'], dest['private_port']))
        self.say(f'[private -> {name}] {self.name}: {text}')

    def stop(self, announce=True):
        if announce and self.running.is_set():
            try:
                self.announce('leave')
            except OSError:
                pass
        self.running.clear()
        self.shared.close()
        self.direct.close()

    def run(self):
        if not self.start():
            return 2
        try:
            while self.running.is_set():
                try:
                    line = input()
                except EOFError:
                    break
                if line == '/quit':
                    break
                if line == '/users':
                    self.users()
                elif line.startswith('/msg '):
                    parts = line.split(' ', 2)
                    if len(parts) == 3 and parts[1] and parts[2]:
                        self.private(parts[1], parts[2])
                    else:
                        self.say('Usage: /msg NAME TEXT')
                elif line.startswith('/'):
                    self.say('Unknown command. Try /users, /msg NAME TEXT, /quit')
                elif line:
                    self.general(line)
                if self.conflict.is_set():
                    self.say('ERROR: conflicting name detected; exiting.')
                    return 2
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()
        return 0


def main():
    parser = argparse.ArgumentParser(description='Peer-to-peer LAN chat over direct UDP sockets')
    parser.add_argument('name', help='Unique chat name (no whitespace, max 32 characters)')
    parser.add_argument('port', type=int, help='Common UDP multicast port')
    parser.add_argument('passphrase', help='Shared secret for encrypting private messages')
    args = parser.parse_args()
    if not is_name(args.name) or not 1024 <= args.port <= 65535 or not args.passphrase.strip():
        parser.error('name must be 1-32 printable characters without spaces; port must be 1024-65535')
    try:
        chat = LANChat(args.name, args.port, args.passphrase)
    except OSError as ex:
        parser.error(f'failed to initialize UDP sockets: {ex}')
    raise SystemExit(chat.run())


if __name__ == '__main__':
    main()
