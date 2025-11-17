# main.py
# Start distributed banking system with multiple servers

import asyncio
from src.banking_server import BankingServer
from src.config import SERVERS


async def main():
    """
    Start all banking servers concurrently
    
    Process:
    1. Create BankingServer instance for each configuration
    2. Start all servers using asyncio.gather()
    3. Each server will:
       - Initialize accounts
       - Connect to other servers via WebSocket
       - Participate in leader election
       - Start heartbeat monitoring
       - Serve REST API
    """
    print("""
╔════════════════════════════════════════════════════════════╗
║   DISTRIBUTED BANKING SYSTEM - Python Implementation       ║
║   - Leader Election (Bully Algorithm)                      ║
║   - Clock Sync (Lamport + Berkeley)                        ║
║   - Transaction Ordering & Replication                     ║
╚════════════════════════════════════════════════════════════╝
    """)
    
    # Create server instances
    banking_servers = [
        BankingServer(server.id, SERVERS)
        for server in SERVERS
    ]
    
    # Start all servers concurrently
    tasks = [server.run() for server in banking_servers]
    
    print("✓ All servers started")
    print("✓ Leader election in progress...")
    print("✓ Ready for transactions\n")
    print("Available Endpoints:")
    print("- GET http://localhost:800X/health")
    print("- GET http://localhost:800X/account/{account_id}")
    print("- POST http://localhost:800X/transaction")
    print("- POST http://localhost:800X/trigger-election (test)")
    print("- GET http://localhost:800X/transactions")
    print("\nAccounts: ACC001, ACC002, ACC003\n")
    
    # Run all servers
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
