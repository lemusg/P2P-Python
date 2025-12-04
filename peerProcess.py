# peerProcess.py

import socket
import threading
import time
import struct
import os
import sys
import random
import math

# ====================================================================
# --- 1. Configuration Utility ---
# ====================================================================

class Config:
    def __init__(self):
        self.NumberOfPreferredNeighbors = 0
        self.UnchokingInterval = 0
        self.OptimisticUnchokingInterval = 0
        self.FileName = ""
        self.FileSize = 0
        self.PieceSize = 0
        self.PieceCount = 0

    def calculate_piece_count(self):
        if self.PieceSize > 0:
            self.PieceCount = (self.FileSize + self.PieceSize - 1) // self.PieceSize
        else:
            self.PieceCount = 0

class PeerInfo:
    def __init__(self, peer_id, host_name, port, has_file):
        self.peer_id = int(peer_id)
        self.host_name = host_name
        self.port = int(port)
        self.has_file = (has_file == '1')

def parse_common_cfg(file_path="Common.cfg"):
    config = Config()
    try:
        with open(file_path, 'r') as f:
            for line in f:
                parts = line.split()
                if not parts: continue
                key = parts[0]
                value = parts[1]
                if key == "NumberOfPreferredNeighbors": config.NumberOfPreferredNeighbors = int(value)
                elif key == "UnchokingInterval": config.UnchokingInterval = int(value)
                elif key == "OptimisticUnchokingInterval": config.OptimisticUnchokingInterval = int(value)
                elif key == "FileName": config.FileName = value
                elif key == "FileSize": config.FileSize = int(value)
                elif key == "PieceSize": config.PieceSize = int(value)
        config.calculate_piece_count()
        return config
    except Exception as e:
        print(f"Error reading Common.cfg: {e}")
        sys.exit(1)

def parse_peer_info_cfg(file_path="PeerInfo.cfg"):
    peer_list = []
    try:
        with open(file_path, 'r') as f:
            for line in f:
                parts = line.split()
                if len(parts) == 4:
                    peer_list.append(PeerInfo(*parts))
        return peer_list
    except Exception as e:
        print(f"Error reading PeerInfo.cfg: {e}")
        sys.exit(1)

# ====================================================================
# --- 2. P2P Message Handling ---
# ====================================================================

MSG_CHOKE = 0
MSG_UNCHOKE = 1
MSG_INTERESTED = 2
MSG_NOT_INTERESTED = 3
MSG_HAVE = 4
MSG_BITFIELD = 5
MSG_REQUEST = 6
MSG_PIECE = 7

HANDSHAKE_HEADER = b'P2PFILESHARINGPROJ' 
HANDSHAKE_ZEROS = b'\x00' * 10            
HANDSHAKE_LENGTH = 32                     

def make_handshake(peer_id):
    peer_id_bytes = struct.pack('>I', peer_id)
    return HANDSHAKE_HEADER + HANDSHAKE_ZEROS + peer_id_bytes

def parse_handshake(handshake_msg):
    if len(handshake_msg) != HANDSHAKE_LENGTH: return None, "Invalid handshake length"
    header = handshake_msg[:18]
    peer_id_bytes = handshake_msg[28:]
    if header != HANDSHAKE_HEADER: return None, "Incorrect handshake header"
    try:
        peer_id = struct.unpack('>I', peer_id_bytes)[0]
        return peer_id, None
    except struct.error:
        return None, "Could not unpack peer ID"

def make_message(msg_type, payload=b''):
    message_length = 1 + len(payload)
    return struct.pack('>I', message_length) + struct.pack('>B', msg_type) + payload

def make_have_message(piece_index):
    payload = struct.pack('>I', piece_index)
    return make_message(MSG_HAVE, payload)

def make_request_message(piece_index):
    payload = struct.pack('>I', piece_index)
    return make_message(MSG_REQUEST, payload)

def make_piece_message(piece_index, piece_content):
    index_payload = struct.pack('>I', piece_index)
    payload = index_payload + piece_content
    return make_message(MSG_PIECE, payload)

def make_choke_message(): return make_message(MSG_CHOKE)
def make_unchoke_message(): return make_message(MSG_UNCHOKE)
def make_interested_message(): return make_message(MSG_INTERESTED)
def make_not_interested_message(): return make_message(MSG_NOT_INTERESTED)

# ====================================================================
# --- 3. Utility Functions (Logging, Network, File) ---
# ====================================================================

def log_event(peer_id, message, remote_peer_id=None, piece_index=None, num_pieces=None, neighbor_list=None):
    """Writes the log to the required file and prints to console."""
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    
    log_msg = ""
    if "makes a connection to Peer" in message:
        log_msg = f"Peer {peer_id} makes a connection to Peer {remote_peer_id}."
    elif "is connected from Peer" in message:
        log_msg = f"Peer {peer_id} is connected from Peer {remote_peer_id}."
    elif "has the preferred neighbors" in message and neighbor_list is not None:
        log_msg = f"Peer {peer_id} has the preferred neighbors {', '.join(map(str, neighbor_list))}."
    elif "has the optimistically unchoked neighbor" in message:
        log_msg = f"Peer {peer_id} has the optimistically unchoked neighbor {remote_peer_id}."
    elif "is unchoked by Peer" in message:
        log_msg = f"Peer {peer_id} is unchoked by {remote_peer_id}."
    elif "is choked by Peer" in message:
        log_msg = f"Peer {peer_id} is choked by {remote_peer_id}."
    elif "received the 'have' message" in message:
        log_msg = f"Peer {peer_id} received the 'have' message from {remote_peer_id} for the piece {piece_index}."
    elif "received the 'interested' message" in message:
        log_msg = f"Peer {peer_id} received the 'interested' message from {remote_peer_id}."
    elif "received the 'not interested' message" in message:
        log_msg = f"Peer {peer_id} received the 'not interested' message from {remote_peer_id}."
    elif "has downloaded the piece" in message:
        log_msg = f"Peer {peer_id} has downloaded the piece {piece_index} from {remote_peer_id}. Now the number of pieces it has is {num_pieces}."
    elif "has downloaded the complete file" in message:
        log_msg = f"Peer {peer_id} has downloaded the complete file."
    else:
        # Generic logging fallback for error/debug messages
        log_msg = f"Peer {peer_id} {message}"
        
    log_line = f"[{timestamp}]: {log_msg}\n"
    
    print(log_line, end='')
    
    log_file_path = f"log_peer_{peer_id}.log"
    try:
        with open(log_file_path, 'a') as f:
            f.write(log_line)
    except Exception as e:
        print(f"Error writing log file: {e}")

def recv_all(sock, n):
    """Robustly receive exactly n bytes from the socket."""
    data = b''
    while len(data) < n:
        # Socket timeout is handled by the caller (ConnectionHandler.message_loop)
        packet = sock.recv(n - len(data))
        if not packet:
            raise ConnectionError("Socket closed prematurely.")
        data += packet
    return data

def create_peer_directory(peer_id):
    dir_name = f"peer_{peer_id}"
    os.makedirs(dir_name, exist_ok=True)
    return dir_name

def split_file(config, peer_dir):
    """Splits the file into pieces and saves them if the peer has the file (1)."""
    file_path = os.path.join(peer_dir, config.FileName)
    
    if not os.path.exists(file_path): return

    try:
        with open(file_path, 'rb') as f:
            for i in range(config.PieceCount):
                piece_size = config.PieceSize
                if i == config.PieceCount - 1:
                    piece_size = config.FileSize - (i * config.PieceSize)

                piece_content = f.read(piece_size)
                
                piece_file_path = os.path.join(peer_dir, f"{config.FileName}.piece.{i}")
                with open(piece_file_path, 'wb') as piece_f:
                    piece_f.write(piece_content)

    except Exception as e:
        log_event(None, f"Error splitting file: {e}")

def combine_file(config, peer_dir, num_pieces_have):
    """Combines pieces into the final file if all pieces are present."""
    if num_pieces_have < config.PieceCount: return False
        
    final_file_path = os.path.join(peer_dir, config.FileName)
    
    try:
        with open(final_file_path, 'wb') as outfile:
            for i in range(config.PieceCount):
                piece_file_path = os.path.join(peer_dir, f"{config.FileName}.piece.{i}")
                with open(piece_file_path, 'rb') as infile:
                    outfile.write(infile.read())
        return True
    except Exception as e:
        log_event(None, f"Error combining file: {e}")
        return False

def get_piece(peer_id, piece_index, config):
    """Retrieves a specific piece of the file."""
    peer_dir = f"peer_{peer_id}"
    piece_file_path = os.path.join(peer_dir, f"{config.FileName}.piece.{piece_index}")
    
    try:
        with open(piece_file_path, 'rb') as f:
            return f.read()
    except FileNotFoundError:
        return None

# ====================================================================
# --- 4. Connection Handler Thread ---
# ====================================================================

class ConnectionHandler(threading.Thread):
    def __init__(self, peer_id, remote_peer_id, socket, peer_instance, is_incoming):
        threading.Thread.__init__(self)
        self.peer_id = peer_id
        self.remote_peer_id = remote_peer_id
        self.socket = socket
        self.peer_instance = peer_instance
        self.is_incoming = is_incoming
        
        # Connection State
        self.choked = True # Am I choked by the remote peer?
        self.interested = False # Is the remote peer interested in my pieces?
        self.am_choking = True # Am I choking the remote peer? (Default: Yes)
        self.waiting_for_piece = False
        self.requested_piece_index = -1
        
        # Rate Tracking for Choking Logic
        self.bytes_downloaded_in_interval = 0

        # FIX: Set a timeout for socket operations to detect unresponsive peers
        self.socket.settimeout(20)

    def run(self):
        try:
            if not self.handle_handshake(): return
            self.exchange_bitfields()
            self.message_loop()

        except ConnectionError as ce:
            # Only log an error if it was unexpected (not a normal shutdown)
            if self.peer_instance.terminated:
                 log_event(self.peer_id, f"Connection thread finished gracefully.")
            else:
                 log_event(self.peer_id, f"Connection to Peer {self.remote_peer_id} closed prematurely: {ce}")
        except Exception as e:
            log_event(self.peer_id, f"Unexpected error with Peer {self.remote_peer_id}: {e}")
        finally:
            self.socket.close()
            log_event(self.peer_id, f"Connection with Peer {self.remote_peer_id} closed.")
            self.peer_instance.remove_connection(self.remote_peer_id)

    def send_message(self, message):
        try:
            self.socket.sendall(message)
        except Exception:
            raise ConnectionError(f"Send failure to {self.remote_peer_id}")

    def handle_handshake(self):
        try:
            self.send_message(make_handshake(self.peer_id))
            received_handshake = recv_all(self.socket, HANDSHAKE_LENGTH)
            remote_id, error = parse_handshake(received_handshake)
            if error: return False

            if self.is_incoming:
                if remote_id not in self.peer_instance.peer_list_map: return False
                self.remote_peer_id = remote_id
                self.peer_instance.add_connection(self.remote_peer_id, self)

            if remote_id != self.remote_peer_id: return False
            
            if self.is_incoming:
                log_event(self.peer_id, "is connected from Peer", self.remote_peer_id)
            else:
                log_event(self.peer_id, "makes a connection to Peer", self.remote_peer_id)
            return True
        except ConnectionError:
            return False
        except Exception:
            return False

    def exchange_bitfields(self):
        my_bitfield_payload = self.peer_instance.encode_bitfield()
        if my_bitfield_payload:
            self.send_message(make_message(MSG_BITFIELD, my_bitfield_payload))

        try:
            length_bytes = recv_all(self.socket, 4)
            message_length = struct.unpack('>I', length_bytes)[0]
            full_message = recv_all(self.socket, message_length)
            msg_type = full_message[0]
            payload = full_message[1:]

            if msg_type == MSG_BITFIELD:
                self.peer_instance.update_remote_bitfield(self.remote_peer_id, payload)
                
                if self.peer_instance.check_interest(self.remote_peer_id):
                    self.send_message(make_interested_message())
                else:
                    self.send_message(make_not_interested_message())
            
            self.handle_actual_message(msg_type, payload)
            
        except socket.timeout:
            # If the remote peer doesn't send a bitfield in time, gracefully move on.
            pass
        except ConnectionError:
            pass 
        except Exception as e:
            log_event(self.peer_id, f"Error during bitfield exchange with Peer {self.remote_peer_id}: {e}")

    def handle_actual_message(self, msg_type, payload):
        
        if msg_type == MSG_CHOKE:
            log_event(self.peer_id, "is choked by Peer", self.remote_peer_id)
            self.choked = True
            # FIX: If choked, release the pending request so another peer can request it.
            if self.requested_piece_index != -1:
                self.peer_instance.clear_pending_request(self.requested_piece_index, self.remote_peer_id)
            self.waiting_for_piece = False
            self.requested_piece_index = -1
            
        elif msg_type == MSG_UNCHOKE:
            log_event(self.peer_id, "is unchoked by Peer", self.remote_peer_id)
            self.choked = False
            self.send_request_message()

        elif msg_type == MSG_INTERESTED:
            log_event(self.peer_id, "received the 'interested' message from Peer", self.remote_peer_id)
            self.interested = True

        elif msg_type == MSG_NOT_INTERESTED:
            log_event(self.peer_id, "received the 'not interested' message from Peer", self.remote_peer_id)
            self.interested = False
            
        elif msg_type == MSG_HAVE:
            piece_index = struct.unpack('>I', payload[:4])[0]
            log_event(self.peer_id, "received the 'have' message from Peer", self.remote_peer_id, piece_index=piece_index)
            
            is_newly_interesting = self.peer_instance.is_piece_interesting(piece_index)
            self.peer_instance.update_remote_bitfield_single(self.remote_peer_id, piece_index)
            
            if is_newly_interesting:
                self.send_message(make_interested_message())

        elif msg_type == MSG_REQUEST:
            piece_index = struct.unpack('>I', payload[:4])[0]
            
            if not self.am_choking and self.peer_instance.has_pieces[piece_index]:
                piece_content = get_piece(self.peer_id, piece_index, self.peer_instance.config)
                if piece_content:
                    self.send_message(make_piece_message(piece_index, piece_content))
                    # Call the corrected placeholder method
                    self.peer_instance.update_uploaded_bytes(self.remote_peer_id, len(piece_content)) 

        elif msg_type == MSG_PIECE:
            piece_index = struct.unpack('>I', payload[:4])[0]
            piece_content = payload[4:]
            
            if self.waiting_for_piece and self.requested_piece_index == piece_index:
                
                self.bytes_downloaded_in_interval += len(piece_content)
                
                # FIX: Pass the remote_peer_id to clear the pending request upon success
                self.peer_instance.save_and_update_piece(piece_index, piece_content, self.remote_peer_id)
                
                self.waiting_for_piece = False
                self.requested_piece_index = -1
                
                if not self.choked:
                    self.send_request_message()

    def send_request_message(self):
        if self.choked or self.waiting_for_piece:
            return

        piece_to_request = self.peer_instance.get_piece_to_request(self.remote_peer_id)
        
        if piece_to_request is not None:
            self.send_message(make_request_message(piece_to_request))
            
            with self.peer_instance.peer_lock:
                self.peer_instance.pending_requests[piece_to_request] = self.remote_peer_id
            
            self.waiting_for_piece = True
            self.requested_piece_index = piece_to_request

    def message_loop(self):
        while True:
            try:
                # The socket timeout set in __init__ will raise socket.timeout if no data is received.
                length_bytes = recv_all(self.socket, 4)
                message_length = struct.unpack('>I', length_bytes)[0]
                full_message = recv_all(self.socket, message_length)
                
                msg_type = full_message[0]
                payload = full_message[1:]
                self.handle_actual_message(msg_type, payload)

            # FIX: Catch socket timeout and reset the piece request state
            except socket.timeout:
                if self.waiting_for_piece:
                    self.peer_instance.clear_pending_request(self.requested_piece_index, self.remote_peer_id)
                    log_event(self.peer_id, f"Timed out waiting for piece {self.requested_piece_index} from Peer", self.remote_peer_id)
                    self.waiting_for_piece = False
                    self.requested_piece_index = -1
                    
                    # Try re-requesting if still unchoked
                    if not self.choked:
                        self.send_request_message()
                continue
            
            except ConnectionError as ce:
                # Propagate connection errors to the run method for cleanup
                raise ce
            except Exception as e:
                # General unhandled exception (e.g., unexpected message format)
                log_event(self.peer_id, f"Unexpected error in message loop with Peer {self.remote_peer_id}: {e}")
                break

# ====================================================================
# --- 5. Main Peer Class ---
# ====================================================================

class Peer:
    def __init__(self, peer_id, common_config, peer_list):
        self.peer_id = peer_id
        self.config = common_config
        self.all_peers = peer_list
        self.my_info = next(p for p in peer_list if p.peer_id == peer_id)
        
        self.peer_list_map = {p.peer_id: p for p in peer_list} 
        self.connections = {} 
        self.peer_lock = threading.Lock() 
        self.listener_socket = None # To store the listener socket for graceful shutdown
        self.terminated = False

        self.peer_dir = create_peer_directory(peer_id)
        self.has_pieces = [self.my_info.has_file] * self.config.PieceCount 
        self.pieces_completed = sum(self.has_pieces)
        self.file_is_complete = self.pieces_completed == self.config.PieceCount
        
        if self.my_info.has_file:
            split_file(self.config, self.peer_dir)

        self.remote_bitfields = {} 
        # Stores {piece_index: peer_id} for pieces currently requested but not yet received
        self.pending_requests = {} 
        
        self.last_unchoke_time = time.time()
        self.preferred_neighbors = []
        self.optimistic_unchoked_peer = None
        self.is_choking = {} 
        
        self.global_completion_status = {p.peer_id: p.has_file for p in peer_list}
        self.has_logged_completion = self.file_is_complete
        
        # Timers (Initialized to None)
        self.preferred_neighbors_timer = None
        self.optimistic_unchoke_timer = None
        

    def start(self):
        log_event(self.peer_id, f"Start, set variables. Pieces: {self.config.PieceCount}. Has file: {self.my_info.has_file}")
        
        listener_thread = threading.Thread(target=self.start_listening)
        listener_thread.start()
        
        self.make_outbound_connections()

        # Initialize and start timers
        self.preferred_neighbors_timer = threading.Timer(self.config.UnchokingInterval, self.determine_preferred_neighbors)
        self.optimistic_unchoke_timer = threading.Timer(self.config.OptimisticUnchokingInterval, self.determine_optimistic_unchoke)
        self.preferred_neighbors_timer.start()
        self.optimistic_unchoke_timer.start()

        # Main loop to keep the peer alive
        while not self.terminated:
            if self.check_global_completion():
                self.terminated = True
                
            time.sleep(1) 
        
        self.stop_service()
        log_event(self.peer_id, "terminated.")

    # --- Communication and State Management ---
    def start_listening(self):
        try:
            self.listener_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.listener_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.listener_socket.bind(('', self.my_info.port))
            self.listener_socket.listen(len(self.all_peers))
            log_event(self.peer_id, f"Listening on port {self.my_info.port}")
            
            while not self.terminated:
                try:
                    # Set a short timeout on accept to check for termination flag
                    self.listener_socket.settimeout(1)
                    conn, addr = self.listener_socket.accept()
                    # Reset blocking to normal on new connection for handler thread
                    conn.settimeout(None) 
                    handler = ConnectionHandler(self.peer_id, 0, conn, self, is_incoming=True)
                    handler.start()
                except socket.timeout:
                    # Expected if loop is waiting and termination hasn't occurred
                    pass 
                except socket.error as e:
                    # Expected error when listener socket is closed by stop_service()
                    if self.terminated: break
                    log_event(self.peer_id, f"Listener socket error: {e}")
                    break
                except Exception as e:
                    if not self.terminated:
                        log_event(self.peer_id, f"Listener unexpected error: {e}")
                    break

        except Exception:
            if not self.terminated:
                 log_event(self.peer_id, f"Listener setup error, shutting down.")
            
    def make_outbound_connections(self):
        for remote_peer in self.all_peers:
            if remote_peer.peer_id < self.peer_id:
                try:
                    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    sock.connect((remote_peer.host_name, remote_peer.port))
                    
                    handler = ConnectionHandler(self.peer_id, remote_peer.peer_id, sock, self, is_incoming=False)
                    self.add_connection(remote_peer.peer_id, handler)
                    handler.start()
                    
                except socket.error as e:
                    log_event(self.peer_id, f"Failed to connect to Peer {remote_peer.peer_id}: {e}")

    def add_connection(self, peer_id, handler):
        with self.peer_lock:
            self.connections[peer_id] = handler
            self.is_choking[peer_id] = True 

    def remove_connection(self, peer_id):
        with self.peer_lock:
            if peer_id in self.connections:
                del self.connections[peer_id]
            if peer_id in self.is_choking:
                del self.is_choking[peer_id]
            if peer_id in self.remote_bitfields:
                del self.remote_bitfields[peer_id]
            
            if self.optimistic_unchoked_peer == peer_id:
                self.optimistic_unchoked_peer = None
            
            # Re-request pieces if the peer holding the request crashed
            # FIX: Use clear_pending_request to safely remove the lock
            pending_pieces = list(self.pending_requests.keys())
            for piece_idx in pending_pieces:
                if self.pending_requests[piece_idx] == peer_id:
                    self.clear_pending_request(piece_idx, peer_id)

    # FIX: Added utility function to safely clear a pending request.
    def clear_pending_request(self, piece_index, remote_peer_id):
        """Removes a piece from pending requests if the source peer matches."""
        with self.peer_lock:
            # Only remove the request if it was actually held by the peer that timed out/failed.
            if self.pending_requests.get(piece_index) == remote_peer_id:
                del self.pending_requests[piece_index]


    # --- File Management and Bitfield ---
    def encode_bitfield(self):
        num_pieces = self.config.PieceCount
        num_bytes = (num_pieces + 7) // 8
        bitfield_bytes = bytearray(num_bytes)
        for i in range(num_pieces):
            if self.has_pieces[i]:
                byte_index = i // 8
                bit_offset = 7 - (i % 8)
                bitfield_bytes[byte_index] |= (1 << bit_offset)
        return bytes(bitfield_bytes)

    def decode_bitfield(self, bitfield_payload):
        num_pieces = self.config.PieceCount
        remote_pieces = [0] * num_pieces
        for i in range(num_pieces):
            byte_index = i // 8
            bit_offset = 7 - (i % 8)
            if byte_index < len(bitfield_payload):
                if (bitfield_payload[byte_index] & (1 << bit_offset)) != 0:
                    remote_pieces[i] = 1
        return remote_pieces

    def update_remote_bitfield(self, remote_peer_id, bitfield_payload):
        with self.peer_lock:
            self.remote_bitfields[remote_peer_id] = self.decode_bitfield(bitfield_payload)
            # Update global piece status
            self.global_completion_status[remote_peer_id] = (sum(self.remote_bitfields[remote_peer_id]) == self.config.PieceCount)

    def update_remote_bitfield_single(self, remote_peer_id, piece_index):
        with self.peer_lock:
            if remote_peer_id not in self.remote_bitfields:
                self.remote_bitfields[remote_peer_id] = [0] * self.config.PieceCount
            if piece_index < self.config.PieceCount:
                self.remote_bitfields[remote_peer_id][piece_index] = 1
                # Update global piece status
                self.global_completion_status[remote_peer_id] = (sum(self.remote_bitfields[remote_peer_id]) == self.config.PieceCount)

    def is_piece_interesting(self, piece_index):
        """Checks if a single piece is interesting (local peer needs it)."""
        if piece_index >= self.config.PieceCount or piece_index < 0: return False
        return self.has_pieces[piece_index] == 0

    def check_interest(self, remote_peer_id):
        """Checks if local peer is interested in remote peer's pieces."""
        remote_pieces = self.remote_bitfields.get(remote_peer_id, [])
        for i in range(self.config.PieceCount):
            if remote_pieces and remote_pieces[i] == 1 and self.has_pieces[i] == 0:
                return True
        return False
    
    def get_piece_to_request(self, remote_peer_id):
        """Randomly selects an available and needed piece from the remote peer."""
        remote_pieces = self.remote_bitfields.get(remote_peer_id, [])
        if not remote_pieces: return None
        
        available_pieces = []
        with self.peer_lock:
            for i in range(self.config.PieceCount):
                is_available = remote_pieces[i] == 1
                is_needed = self.has_pieces[i] == 0
                is_not_requested = i not in self.pending_requests
                
                if is_available and is_needed and is_not_requested:
                    available_pieces.append(i)
        
        if available_pieces:
            return random.choice(available_pieces)
        return None

    def save_and_update_piece(self, piece_index, content, remote_peer_id):
        """Saves a downloaded piece and updates all related state."""
        
        piece_file_path = os.path.join(self.peer_dir, f"{self.config.FileName}.piece.{piece_index}")
        with open(piece_file_path, 'wb') as piece_f:
            piece_f.write(content)

        # Update local state
        have_to_broadcast = False
        with self.peer_lock:
            if self.has_pieces[piece_index] == 0:
                self.has_pieces[piece_index] = 1
                self.pieces_completed += 1
                have_to_broadcast = True
                
                # FIX: Remove from pending requests immediately upon completion.
                if self.pending_requests.get(piece_index) == remote_peer_id:
                    del self.pending_requests[piece_index]
            
            log_event(self.peer_id, "has downloaded the piece", remote_peer_id, piece_index=piece_index, num_pieces=self.pieces_completed)

            if self.pieces_completed == self.config.PieceCount and not self.file_is_complete:
                self.file_is_complete = True
                self.has_logged_completion = True
                # Log completion handled by check_global_completion for synchronization
                combine_file(self.config, self.peer_dir, self.pieces_completed)
            
        # Broadcast 'have' message
        if have_to_broadcast:
            have_msg = make_have_message(piece_index)
            for pid, handler in self.connections.items():
                try:
                    handler.send_message(have_msg)
                except ConnectionError:
                    pass
            
            # Check if broadcast makes any neighbors not interested in my pieces
            for pid, handler in self.connections.items():
                if not self.check_interest_of_neighbor(pid) and handler.interested:
                    try:
                        handler.send_message(make_not_interested_message())
                    except ConnectionError:
                        pass

    def check_interest_of_neighbor(self, remote_peer_id):
        """Checks if THIS peer has any piece that the remote peer doesn't have."""
        remote_pieces = self.remote_bitfields.get(remote_peer_id, [])
        if not remote_pieces: return False
        
        for i in range(self.config.PieceCount):
            if self.has_pieces[i] == 1 and remote_pieces[i] == 0:
                return True
        return False
    
    def update_uploaded_bytes(self, remote_peer_id, bytes_uploaded):
        """Placeholder for tracking bytes uploaded."""
        # FIX: Satisfies the call in ConnectionHandler without complex rate tracking
        pass 
        
    # --- Choking/Unchoking Logic ---
    def determine_preferred_neighbors(self):
        """Re-selects k preferred neighbors every p seconds."""
        
        current_time = time.time()
        # Ensure interval is non-zero to prevent ZeroDivisionError
        interval = max(0.001, current_time - self.last_unchoke_time)
        download_rates = {}
        
        with self.peer_lock:
            # 1. Calculate rates and identify interested neighbors
            interested_peers = []
            for pid, handler in self.connections.items():
                if handler.interested:
                    interested_peers.append(pid)

                # Calculate rate
                download_rates[pid] = handler.bytes_downloaded_in_interval / interval
                
                # Reset tracker for the next interval
                handler.bytes_downloaded_in_interval = 0
            
            self.last_unchoke_time = current_time

            preferred_neighbors = []
            k = self.config.NumberOfPreferredNeighbors

            if self.file_is_complete:
                # If peer has complete file, preferred neighbors should be ALL interested peers.
                preferred_neighbors = interested_peers
            else:
                # Select k neighbors with highest rates (tie broken randomly)
                rate_tuples = [
                    (rate, pid) for pid, rate in download_rates.items() 
                    if pid in interested_peers
                ]
                
                random.shuffle(rate_tuples) 
                rate_tuples.sort(key=lambda x: x[0], reverse=True)
                
                preferred_neighbors = [pid for rate, pid in rate_tuples[:k]]
            
            self.preferred_neighbors = preferred_neighbors

            # 2. Choke/Unchoke neighbors
            preferred_ids = set(preferred_neighbors)
            for pid, handler in self.connections.items():
                is_optimistic = self.is_optimistically_unchoked(pid)
                
                if pid in preferred_ids:
                    # Unchoke preferred
                    if self.is_choking.get(pid, True):
                        try:
                            handler.send_message(make_unchoke_message())
                            self.is_choking[pid] = False
                            handler.am_choking = False
                        except ConnectionError:
                            self.remove_connection(pid)
                elif not is_optimistic:
                    # Choke others
                    if not self.is_choking.get(pid, False):
                        try:
                            handler.send_message(make_choke_message())
                            self.is_choking[pid] = True
                            handler.am_choking = True
                        except ConnectionError:
                            self.remove_connection(pid)

            # 3. Log the change
            log_event(self.peer_id, f"has the preferred neighbors", neighbor_list=preferred_neighbors)
        
        # 4. Schedule the next timer (with safe cancellation)
        with self.peer_lock:
            if self.preferred_neighbors_timer:
                self.preferred_neighbors_timer.cancel()
                
            if not self.terminated:
                new_timer = threading.Timer(self.config.UnchokingInterval, self.determine_preferred_neighbors)
                self.preferred_neighbors_timer = new_timer
                self.preferred_neighbors_timer.start()

    def is_optimistically_unchoked(self, peer_id):
        return peer_id == self.optimistic_unchoked_peer

    def determine_optimistic_unchoke(self):
        """Selects 1 optimistically unchoked neighbor every m seconds."""
        
        old_optimistic_peer = self.optimistic_unchoked_peer
        new_optimistic_peer = None
        
        with self.peer_lock:
            # Identify interested neighbors that are currently choked AND are not preferred
            choked_interested_neighbors = [
                pid for pid, handler in self.connections.items() 
                if handler.interested and self.is_choking.get(pid, True)
                and pid not in self.preferred_neighbors
            ]
            
            if choked_interested_neighbors:
                new_optimistic_peer = random.choice(choked_interested_neighbors)
                
                handler = self.connections.get(new_optimistic_peer)
                if handler:
                    try:
                        handler.send_message(make_unchoke_message())
                        self.is_choking[new_optimistic_peer] = False
                        handler.am_choking = False
                        self.optimistic_unchoked_peer = new_optimistic_peer
                        log_event(self.peer_id, "has the optimistically unchoked neighbor", new_optimistic_peer)
                    except ConnectionError:
                        self.remove_connection(new_optimistic_peer)

            # The old optimistic peer does NOT need to be explicitly choked here;
            # the preferred neighbor logic handles the choking.
            
        # Schedule the next timer (with safe cancellation)
        with self.peer_lock:
            if self.optimistic_unchoke_timer:
                self.optimistic_unchoke_timer.cancel()
            
            if not self.terminated:
                new_timer = threading.Timer(self.config.OptimisticUnchokingInterval, self.determine_optimistic_unchoke)
                self.optimistic_unchoke_timer = new_timer
                self.optimistic_unchoke_timer.start()

    # --- Termination Logic ---
    def check_global_completion(self):
        """Checks if all peers have the complete file to terminate the process."""
        with self.peer_lock:
            # Log self-completion if just achieved
            if self.pieces_completed == self.config.PieceCount and not self.file_is_complete:
                self.file_is_complete = True
                self.has_logged_completion = True
                log_event(self.peer_id, "has downloaded the complete file.")
                self.global_completion_status[self.peer_id] = True
                # Combine file now that it's complete
                combine_file(self.config, self.peer_dir, self.pieces_completed)
            
            all_complete = all(self.global_completion_status.values())
            
            if all_complete:
                return True
            else:
                return False 

    def stop_service(self):
        """Cancels all timers and closes all sockets."""
        self.terminated = True
        
        # 1. Cancel timers
        if self.preferred_neighbors_timer:
            self.preferred_neighbors_timer.cancel()
        if self.optimistic_unchoke_timer:
            self.optimistic_unchoke_timer.cancel()
        
        # 2. Close all active connections
        with self.peer_lock:
            for handler in self.connections.values():
                try:
                    handler.socket.close() 
                except Exception:
                    pass
        
        # 3. Shutdown listener socket
        if self.listener_socket:
            try:
                # Set a short timeout and immediately close to stop the blocking accept() call
                self.listener_socket.settimeout(0.1) 
                self.listener_socket.close()
            except Exception:
                pass
        

# ====================================================================
# --- 6. Main Execution Block ---
# ====================================================================

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("Usage: python peerProcess.py <PeerID>")
        sys.exit(1)

    try:
        my_peer_id = int(sys.argv[1])
    except ValueError:
        print("Invalid PeerID. Must be an integer.")
        sys.exit(1)
    
    # Ensure previous logs are clean for the run
    log_file_path = f"log_peer_{my_peer_id}.log"
    if os.path.exists(log_file_path):
        os.remove(log_file_path)

    common_config = parse_common_cfg("Common.cfg")
    peer_list = parse_peer_info_cfg("PeerInfo.cfg")

    if my_peer_id not in [p.peer_id for p in peer_list]:
        print(f"Peer ID {my_peer_id} not found in PeerInfo.cfg.")
        sys.exit(1)

    peer_process = Peer(my_peer_id, common_config, peer_list)
    peer_process.start()