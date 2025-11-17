# src/bully_algorithm.py
# Bully Algorithm for Leader Election

import threading
from typing import List, Callable, Optional
from src.types import ServerConfig, Message, MessageType


class BullyAlgorithm:
    """
    Bully Algorithm for Leader Election
    
    How it works:
    - Server with highest ID becomes leader
    - When leader fails, remaining servers elect new leader
    - Simple and deterministic (no ties, no split-brain)
    
    Message flow:
    1. Server N1 detects leader failure
    2. N1 sends ELECTION to all servers with ID > N1
    3. Higher servers respond with ANSWER (I'm alive)
    4. Process with highest ID sends COORDINATOR (I'm leader)
    5. All servers acknowledge and update leader
    
    Advantages:
    - Deterministic: Always highest ID (no ambiguity)
    - Fast convergence: O(n) messages
    - Self-healing: Automatically recovers from failures
    - No external coordinator needed
    
    Best for: Banking (need determinism, not performance)
    """
    
    def __init__(
        self,
        server_id: int,
        all_servers: List[ServerConfig],
        on_leader_elected: Callable[[int], None]
    ):
        """
        Initialize Bully algorithm
        
        Args:
            server_id: This server's ID
            all_servers: List of all server configs in cluster
            on_leader_elected: Callback function when leader elected
                              Called with: leader_id (int)
        """
        self.server_id = server_id
        self.all_servers = all_servers
        self.is_leader = False
        self.election_in_progress = False
        self.on_leader_elected = on_leader_elected
    
    def initiate_election(self) -> None:
        """
        STEP 1: Initiate election after detecting leader failure
        
        Process:
        1. Mark election as in progress
        2. Find all servers with higher ID that are alive
        3. If none exist, become leader immediately
        4. Otherwise, send ELECTION messages and wait for answers
        5. If no ANSWER received within timeout, become leader
        
        Timeout logic:
        - Send ELECTION to higher servers
        - Wait 2 seconds for ANSWER
        - If no ANSWER, assume all higher servers dead
        - Become leader and broadcast COORDINATOR
        """
        if self.election_in_progress:
            return
        
        print(f"\n{'='*60}")
        print(f"[ELECTION] Server {self.server_id} initiating election")
        print(f"{'='*60}\n")
        
        self.election_in_progress = True
        self.is_leader = False
        
        # Find all servers with higher ID that are currently alive
        higher_servers = [
            s for s in self.all_servers
            if s.id > self.server_id and s.is_alive
        ]
        
        if not higher_servers:
            # No higher servers alive - this server is highest ID
            # Becomes leader immediately
            self._become_leader()
        else:
            # Send ELECTION to all higher servers
            for server in higher_servers:
                self._send_election_message(server)
            
            # Wait for ANSWER messages with timeout
            # If higher server is alive, it will send ANSWER
            # and start its own election
            def timeout_election():
                import time
                time.sleep(2)  # 2 second timeout
                
                # After timeout, if still not leader and election in progress,
                # no higher server responded - become leader
                if not self.is_leader and self.election_in_progress:
                    self._become_leader()
            
            timeout_thread = threading.Thread(target=timeout_election, daemon=True)
            timeout_thread.start()
    
    def receive_election_message(self, message: Message) -> None:
        """
        STEP 2: Receive ELECTION message from lower-ID server
        
        Actions:
        1. Send ANSWER back to sender
        2. Start own election (if not already)
        
        Why?
        - ANSWER tells sender "I'm alive and higher"
        - Our election will eventually determine true leader
        
        Args:
            message: ELECTION message from lower-ID server
        """
        print(f"[ELECTION] Server {self.server_id} received election from {message.sender_id}")
        
        # Start own election if not already in progress
        if not self.election_in_progress:
            self.initiate_election()
    
    def receive_answer_message(self, message: Message) -> None:
        """
        STEP 3: Receive ANSWER message (higher server is alive)
        
        Meaning:
        - Sender is alive and has higher ID
        - Sender is handling the election
        - We're not leader
        
        Action:
        - Just acknowledge receipt
        - Continue waiting for COORDINATOR from true leader
        
        Args:
            message: ANSWER message from higher-ID server
        """
        print(f"[ELECTION] Server {self.server_id} received answer from {message.sender_id}")
        # No action needed - higher server is alive and handling election
    
    def receive_coordinator_message(self, message: Message, leader_id: int) -> None:
        """
        STEP 4: Receive COORDINATOR announcement (new leader elected)
        
        Meaning:
        - A server (usually highest remaining) has declared itself leader
        - All servers should accept this and update state
        
        Actions:
        1. End election
        2. Update local leader state
        3. Call callback with new leader ID
        
        Args:
            message: COORDINATOR message
            leader_id: ID of elected leader
        """
        print(f"[ELECTION] Server {self.server_id} received coordinator message: "
              f"Leader is {leader_id}")
        
        self.election_in_progress = False
        self.is_leader = leader_id == self.server_id
        self.on_leader_elected(leader_id)
    
    def _become_leader(self) -> None:
        """
        Become leader and broadcast victory
        
        Actions:
        1. Set is_leader = True
        2. End election
        3. Broadcast COORDINATOR message to all other servers
        4. Call callback
        """
        self.is_leader = True
        self.election_in_progress = False
        
        print(f"[ELECTION] ✓ Server {self.server_id} is now LEADER")
        print(f"{'='*60}\n")
        
        # Broadcast COORDINATOR to all other servers
        # (actual sending happens in BankingServer)
        self.on_leader_elected(self.server_id)
    
    def _send_election_message(self, server: ServerConfig) -> None:
        """
        Send ELECTION message to server
        
        Placeholder - actual sending implemented in BankingServer
        
        Args:
            server: Target server to send to
        """
        print(f"[ELECTION] Sending election to server {server.id}")
    
    def get_is_leader(self) -> bool:
        """Check if this server is currently leader"""
        return self.is_leader
    
    def set_election_in_progress(self, value: bool) -> None:
        """Set election progress flag"""
        self.election_in_progress = value
