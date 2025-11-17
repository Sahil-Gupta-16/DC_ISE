# src/types.py
# Defines all data structures for distributed banking system

from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any
from enum import Enum
from datetime import datetime


class MessageType(str, Enum):
    """Message types for inter-server communication"""
    ELECTION = "election"
    ANSWER = "answer"
    COORDINATOR = "coordinator"
    HEARTBEAT = "heartbeat"
    TRANSACTION = "transaction"
    SYNC_CLOCK = "sync_clock"
    ACK = "ack"


@dataclass
class ServerConfig:
    """
    Server configuration for distributed banking cluster
    
    Attributes:
        id: Unique server identifier (higher ID = higher priority in Bully)
        port: HTTP/WebSocket port number
        host: Hostname or IP address
        is_leader: Whether this server is currently leader
        is_alive: Whether server is responsive
        logical_clock: Lamport logical clock value
        physical_clock: Physical system clock time
    """
    id: int
    port: int
    host: str = "localhost"
    is_leader: bool = False
    is_alive: bool = True
    logical_clock: int = 0
    physical_clock: float = field(default_factory=lambda: datetime.now().timestamp())


@dataclass
class Account:
    """
    Bank account representation
    
    Attributes:
        account_id: Unique account identifier (e.g., ACC001)
        balance: Current account balance in dollars
        last_transaction_timestamp: Lamport clock of last transaction
    """
    account_id: str
    balance: float
    last_transaction_timestamp: int = 0


@dataclass
class Transaction:
    """
    Financial transaction record
    
    Attributes:
        id: Unique transaction UUID
        from_account: Source account ID
        to_account: Destination account ID
        amount: Transaction amount in dollars
        timestamp: Lamport logical clock value (ensures ordering)
        server_id: ID of server that created transaction
        status: Transaction state (pending, committed, aborted)
    """
    id: str
    from_account: str
    to_account: str
    amount: float
    timestamp: int
    server_id: int
    status: str = "committed"


@dataclass
class Message:
    """
    Inter-server message protocol
    
    Attributes:
        type: Message type (election, heartbeat, transaction, etc.)
        sender_id: ID of sending server
        timestamp: Lamport clock value of sender
        data: Optional payload (varies by message type)
        sequence_number: Optional sequence number for ordering
    """
    type: str
    sender_id: int
    timestamp: int
    data: Optional[Dict[str, Any]] = None
    sequence_number: Optional[int] = None


@dataclass
class ClockSyncRequest:
    """
    Berkeley algorithm clock synchronization request
    
    Attributes:
        sender_id: ID of server initiating sync
        sender_time: Sender's physical clock time
        request_id: Unique request identifier
    """
    sender_id: int
    sender_time: float
    request_id: str


@dataclass
class ClockSyncResponse:
    """
    Berkeley algorithm clock synchronization response
    
    Attributes:
        receiver_id: ID of responding server
        receiver_time: Receiver's physical clock time
        sender_time: Original sender time (for RTT calculation)
        request_id: Unique request identifier
    """
    receiver_id: int
    receiver_time: float
    sender_time: float
    request_id: str
