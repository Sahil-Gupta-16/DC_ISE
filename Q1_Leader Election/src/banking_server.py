# src/banking_server.py
# Distributed Banking Server - Core implementation

import asyncio
import json
import uuid
import time
from typing import Dict, Optional, List
import websockets
from websockets.server import WebSocketServerProtocol
from fastapi import FastAPI, HTTPException, Request
import uvicorn

from src.types import (
    ServerConfig, Account, Transaction, Message, 
    MessageType, ClockSyncRequest, ClockSyncResponse
)
from src.lamport_clock import LamportClock
from src.clock_synchronizer import ClockSynchronizer
from src.bully_algorithm import BullyAlgorithm


class BankingServer:
    """
    Distributed Banking Server
    
    Features:
    - Leader election via Bully algorithm
    - Lamport clocks for transaction ordering
    - Berkeley clock synchronization
    - Automatic leader failure detection via heartbeat
    - Transaction replication to all servers
    - REST API for clients
    - WebSocket for inter-server communication
    """
    
    def __init__(self, server_id: int, all_servers: List[ServerConfig]):
        """
        Initialize banking server
        
        Args:
            server_id: This server's unique ID
            all_servers: Configuration for all servers in cluster
        """
        self.server_config = next(s for s in all_servers if s.id == server_id)
        self.all_servers = all_servers
        
        # Core distributed system components
        self.lamport_clock = LamportClock()
        self.clock_sync = ClockSynchronizer()
        self.bully_algorithm = BullyAlgorithm(
            server_id,
            all_servers,
            self.on_leader_elected
        )
        
        # Banking data structures
        self.accounts: Dict[str, Account] = {}
        self.transaction_log: List[Transaction] = []
        
        # Inter-server communication
        self.server_connections: Dict[int, WebSocketServerProtocol] = {}
        self.last_heartbeat: Dict[int, float] = {}
        self.heartbeat_timeout = 5.0  # 5 seconds
        
        # REST API
        self.app = FastAPI(title=f"Banking Server {server_id}")
        self._setup_routes()
        
        # Initialize accounts
        self._initialize_accounts()
    
    def _initialize_accounts(self) -> None:
        """Initialize sample bank accounts for testing"""
        self.accounts["ACC001"] = Account("ACC001", 1000.0)
        self.accounts["ACC002"] = Account("ACC002", 2000.0)
        self.accounts["ACC003"] = Account("ACC003", 500.0)
        
        print(f"[INIT] Initialized {len(self.accounts)} accounts")
    
    def _setup_routes(self) -> None:
        """Setup REST API routes using FastAPI"""
        
        @self.app.get("/health")
        async def health_check():
            """
            Health check endpoint
            Returns: Server status, leader info, clock values
            """
            return {
                "server_id": self.server_config.id,
                "is_leader": self.server_config.is_leader,
                "logical_clock": self.lamport_clock.get_value(),
                "physical_clock": self.clock_sync.get_time(),
                "accounts_count": len(self.accounts),
                "transactions_count": len(self.transaction_log),
                "status": "healthy"
            }
        
        @self.app.get("/account/{account_id}")
        async def get_account(account_id: str):
            """
            Get account balance
            
            Args:
                account_id: Account identifier (e.g., ACC001)
            
            Returns:
                Account details including balance and server info
            
            Raises:
                404: If account not found
            """
            if account_id not in self.accounts:
                raise HTTPException(status_code=404, detail="Account not found")
            
            account = self.accounts[account_id]
            return {
                "account_id": account.account_id,
                "balance": account.balance,
                "server_id": self.server_config.id,
                "is_leader": self.server_config.is_leader,
                "logical_clock": self.lamport_clock.get_value()
            }
        
        @self.app.post("/transaction")
        async def perform_transaction(request: Request):
            """
            Perform financial transaction (only accepts on leader)
            
            Request JSON:
                {
                    "from_account": "ACC001",
                    "to_account": "ACC002",
                    "amount": 100.0
                }
            
            Returns:
                Transaction details if successful
            
            Raises:
                403: If not leader
                400: If validation fails (insufficient balance, invalid account)
            """
            if not self.server_config.is_leader:
                leader = self._find_leader()
                raise HTTPException(
                    status_code=403,
                    detail=f"Not leader. Redirect to leader {leader}"
                )
            
            data = await request.json()
            from_acc = data.get("from_account")
            to_acc = data.get("to_account")
            amount = data.get("amount")
            
            try:
                transaction = self._create_transaction(from_acc, to_acc, amount)
                return {
                    "transaction_id": transaction.id,
                    "status": transaction.status,
                    "timestamp": transaction.timestamp,
                    "from_account": from_acc,
                    "to_account": to_acc,
                    "amount": amount
                }
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
        
        @self.app.get("/transactions")
        async def get_transactions():
            """
            Get sorted transaction history
            
            Returns:
                Transactions sorted by Lamport timestamp
            """
            sorted_txns = sorted(self.transaction_log, key=lambda t: t.timestamp)
            return {
                "transactions": [
                    {
                        "id": t.id,
                        "from_account": t.from_account,
                        "to_account": t.to_account,
                        "amount": t.amount,
                        "timestamp": t.timestamp,
                        "server_id": t.server_id,
                        "status": t.status
                    }
                    for t in sorted_txns
                ],
                "server_info": {
                    "id": self.server_config.id,
                    "is_leader": self.server_config.is_leader,
                    "logical_clock": self.lamport_clock.get_value()
                }
            }
        
        @self.app.post("/trigger-election")
        async def trigger_election():
            """Manually trigger leader election (for testing)"""
            print(f"\n{'='*60}")
            print(f"[TEST] Manual election triggered on server {self.server_config.id}")
            print(f"{'='*60}\n")
            self.bully_algorithm.initiate_election()
            return {"status": "Election initiated"}
        
        @self.app.post("/check-leader")
        async def check_leader():
            """Force leader health check"""
            self._check_leader_health()
            return {"status": "Leader health check completed"}
    
    def _create_transaction(self, from_account: str, to_account: str, amount: float) -> Transaction:
        """
        Create and execute a transaction
        
        Process:
        1. Validate accounts exist
        2. Check sufficient balance
        3. Increment Lamport clock
        4. Debit source, credit destination
        5. Log transaction
        6. Replicate to all servers
        
        Args:
            from_account: Source account ID
            to_account: Destination account ID
            amount: Transaction amount in dollars
        
        Returns:
            Transaction object
        
        Raises:
            ValueError: If validation fails
        """
        if from_account not in self.accounts or to_account not in self.accounts:
            raise ValueError("Account not found")
        
        from_acc = self.accounts[from_account]
        to_acc = self.accounts[to_account]
        
        if from_acc.balance < amount:
            raise ValueError("Insufficient balance")
        
        # Create transaction with Lamport timestamp
        timestamp = self.lamport_clock.increment()
        transaction = Transaction(
            id=str(uuid.uuid4()),
            from_account=from_account,
            to_account=to_account,
            amount=amount,
            timestamp=timestamp,
            server_id=self.server_config.id,
            status="committed"
        )
        
        # Execute transaction
        from_acc.balance -= amount
        to_acc.balance += amount
        from_acc.last_transaction_timestamp = timestamp
        to_acc.last_transaction_timestamp = timestamp
        
        self.transaction_log.append(transaction)
        
        print(f"[TRANSACTION] {from_account} -> {to_account}: ${amount} (Clock: {timestamp})")
        
        # Replicate to all servers
        self._replicate_transaction(transaction)
        
        return transaction
    
    def _replicate_transaction(self, transaction: Transaction) -> None:
        """
        Replicate transaction to all other servers
        
        Ensures all servers have same state (eventual consistency)
        
        Args:
            transaction: Transaction to replicate
        """
        message = Message(
            type=MessageType.TRANSACTION,
            sender_id=self.server_config.id,
            timestamp=transaction.timestamp,
            data={
                "id": transaction.id,
                "from_account": transaction.from_account,
                "to_account": transaction.to_account,
                "amount": transaction.amount,
                "timestamp": transaction.timestamp,
                "server_id": transaction.server_id,
                "status": transaction.status
            }
        )
        self._broadcast(message)
    
    def _process_transaction(self, transaction_data: Dict) -> None:
        """
        Process replicated transaction from leader
        
        Args:
            transaction_data: Transaction dict from replication message
        """
        from_acc = self.accounts.get(transaction_data["from_account"])
        to_acc = self.accounts.get(transaction_data["to_account"])
        
        if from_acc and to_acc:
            from_acc.balance -= transaction_data["amount"]
            to_acc.balance += transaction_data["amount"]
            
            transaction = Transaction(
                id=transaction_data["id"],
                from_account=transaction_data["from_account"],
                to_account=transaction_data["to_account"],
                amount=transaction_data["amount"],
                timestamp=transaction_data["timestamp"],
                server_id=transaction_data["server_id"],
                status=transaction_data["status"]
            )
            
            self.transaction_log.append(transaction)
            print(f"[REPLICATE] Transaction {transaction.id} applied (Clock: {transaction.timestamp})")
    
    async def connect_to_server(self, server: ServerConfig) -> None:
        """
        Connect to another server via WebSocket
        
        Creates persistent connection for inter-server communication
        
        Args:
            server: Target server configuration
        """
        if server.id == self.server_config.id:
            return
        
        uri = f"ws://{server.host}:{server.port}/ws?server_id={self.server_config.id}"
        
        try:
            async with websockets.connect(uri) as websocket:
                print(f"[WS] Connected to Server {server.id}")
                self.server_connections[server.id] = websocket
                self.last_heartbeat[server.id] = time.time()
                
                try:
                    async for message_str in websocket:
                        await self._handle_message(message_str, server.id)
                except websockets.exceptions.ConnectionClosed:
                    print(f"[DISCONNECT] Server {server.id} disconnected")
                    self.server_connections.pop(server.id, None)
                    server.is_alive = False
        except Exception as e:
            print(f"[WS] Failed to connect to server {server.id}: {e}")
            server.is_alive = False
    
    async def _handle_message(self, message_str: str, from_server_id: int) -> None:
        """
        Handle incoming message from another server
        
        Message types:
        - ELECTION: Start election process
        - ANSWER: Response to election
        - COORDINATOR: Leader announcement
        - TRANSACTION: Replicated transaction
        - HEARTBEAT: Liveness check
        - SYNC_CLOCK: Clock synchronization
        
        Args:
            message_str: JSON message string
            from_server_id: ID of sending server
        """
        try:
            data = json.loads(message_str)
            message = Message(
                type=data["type"],
                sender_id=data["sender_id"],
                timestamp=data["timestamp"],
                data=data.get("data")
            )
            
            # Update Lamport clock from received message
            self.lamport_clock.update(message.timestamp)
            self.last_heartbeat[from_server_id] = time.time()
            
            if message.type == MessageType.ELECTION:
                self.bully_algorithm.receive_election_message(message)
                await self._send_message(from_server_id, Message(
                    type=MessageType.ANSWER,
                    sender_id=self.server_config.id,
                    timestamp=self.lamport_clock.increment()
                ))
            
            elif message.type == MessageType.ANSWER:
                self.bully_algorithm.receive_answer_message(message)
            
            elif message.type == MessageType.COORDINATOR:
                leader_id = message.data.get("leader_id") if message.data else from_server_id
                self.bully_algorithm.receive_coordinator_message(message, leader_id)
            
            elif message.type == MessageType.TRANSACTION:
                self._process_transaction(message.data)
            
            elif message.type == MessageType.SYNC_CLOCK:
                await self._handle_clock_sync_request(message, from_server_id)
        
        except json.JSONDecodeError:
            print(f"[ERROR] Failed to parse message: {message_str}")
    
    async def _handle_clock_sync_request(self, message: Message, from_server_id: int) -> None:
        """
        Handle clock synchronization request
        
        Args:
            message: Sync request message
            from_server_id: Sending server ID
        """
        if message.data.get("sender_id") == self.server_config.id:
            # It's a response to our request
            adjustment = self.clock_sync.process_response(
                ClockSyncResponse(**message.data),
                time.time()
            )
            self.clock_sync.adjust_clock(adjustment)
        else:
            # It's a sync request from leader
            request = ClockSyncRequest(**message.data)
            response = self.clock_sync.create_sync_response(request, self.server_config.id)
            
            await self._send_message(from_server_id, Message(
                type=MessageType.SYNC_CLOCK,
                sender_id=self.server_config.id,
                timestamp=self.lamport_clock.increment(),
                data={
                    "receiver_id": response.receiver_id,
                    "receiver_time": response.receiver_time,
                    "sender_time": response.sender_time,
                    "request_id": response.request_id
                }
            ))
    
    def _start_heartbeat_monitoring(self) -> None:
        """
        Start background heartbeat monitoring
        
        Monitors leader liveness
        """
        async def heartbeat_loop():
            while True:
                await asyncio.sleep(3)
                self._check_leader_health()
                
                # Send heartbeat
                message = Message(
                    type=MessageType.HEARTBEAT,
                    sender_id=self.server_config.id,
                    timestamp=self.lamport_clock.increment()
                )
                self._broadcast_sync(message)
        
        asyncio.create_task(heartbeat_loop())
    
    def _check_leader_health(self) -> None:
        """
        Check if leader is alive via heartbeat
        
        If leader timeout > 5 seconds, initiate election
        """
        leader = self._find_leader()
        if leader is None:
            return
        
        last_heartbeat_time = self.last_heartbeat.get(leader, time.time())
        time_since_heartbeat = time.time() - last_heartbeat_time
        
        if time_since_heartbeat > self.heartbeat_timeout:
            print(f"\n{'!'*60}")
            print(f"[FAILURE] Leader {leader} failed to send heartbeat "
                  f"({time_since_heartbeat:.1f}s > {self.heartbeat_timeout}s)")
            print(f"{'!'*60}\n")
            
            leader_server = next((s for s in self.all_servers if s.id == leader), None)
            if leader_server:
                leader_server.is_alive = False
            
            self.bully_algorithm.initiate_election()
    
    def _broadcast_sync(self, message: Message) -> None:
        """Broadcast message synchronously to all servers"""
        for server in self.all_servers:
            if server.id != self.server_config.id and server.is_alive:
                asyncio.create_task(self._send_message(server.id, message))
    
    def _broadcast(self, message: Message) -> None:
        """Broadcast message"""
        self._broadcast_sync(message)
    
    async def _send_message(self, server_id: int, message: Message) -> None:
        """
        Send message to specific server
        
        Args:
            server_id: Target server ID
            message: Message to send
        """
        websocket = self.server_connections.get(server_id)
        if websocket:
            try:
                await websocket.send(json.dumps({
                    "type": message.type,
                    "sender_id": message.sender_id,
                    "timestamp": message.timestamp,
                    "data": message.data
                }))
            except Exception as e:
                print(f"[ERROR] Failed to send message to server {server_id}: {e}")
    
    def _find_leader(self) -> Optional[int]:
        """Find current leader server ID"""
        leader = next((s for s in self.all_servers if s.is_leader), None)
        return leader.id if leader else None
    
    def on_leader_elected(self, leader_id: int) -> None:
        """
        Callback when leader is elected
        
        Args:
            leader_id: ID of newly elected leader
        """
        server = next((s for s in self.all_servers if s.id == leader_id), None)
        if server:
            server.is_leader = True
            self.server_config.is_leader = leader_id == self.server_config.id
            
            print(f"[LEADER] Server {leader_id} is now the leader\n")
            
            # Broadcast coordinator message
            coordinator_msg = Message(
                type=MessageType.COORDINATOR,
                sender_id=self.server_config.id,
                timestamp=self.lamport_clock.increment(),
                data={"leader_id": leader_id}
            )
            for s in self.all_servers:
                if s.id != self.server_config.id:
                    asyncio.create_task(self._send_message(s.id, coordinator_msg))
    
    async def run(self) -> None:
        """
        Start banking server
        
        Process:
        1. Print startup message
        2. Add WebSocket endpoint to FastAPI
        3. Connect to other servers
        4. Start heartbeat monitoring
        5. Initiate leader election
        6. Run FastAPI server
        """
        print(f"\n[START] Banking Server {self.server_config.id} starting on "
              f"port {self.server_config.port}")
        
        # Add WebSocket route
        @self.app.websocket("/ws")
        async def websocket_endpoint(websocket):
            await websocket.accept()
            print(f"[WS] Client connected")
            try:
                async for message_str in websocket:
                    await self._handle_message(message_str, websocket.client_address[1])
            except Exception as e:
                print(f"[WS] Error: {e}")
        
        # Connect to other servers
        await asyncio.sleep(0.5)
        for server in self.all_servers:
            if server.id != self.server_config.id:
                asyncio.create_task(self.connect_to_server(server))
        
        # Start monitoring
        self._start_heartbeat_monitoring()
        
        # Initiate leader election
        await asyncio.sleep(1)
        self.bully_algorithm.initiate_election()
        
        # Run FastAPI server
        config = uvicorn.Config(
            self.app,
            host=self.server_config.host,
            port=self.server_config.port,
            log_level="critical"
        )
        server = uvicorn.Server(config)
        await server.serve()
