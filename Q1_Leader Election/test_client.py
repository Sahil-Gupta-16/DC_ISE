# test_client.py
# Test client for distributed banking system

import requests
import json
import time
from typing import Dict, Any


class BankingClient:
    """Client for testing distributed banking system via REST API"""
    
    def __init__(self, base_url: str = "http://localhost:8001"):
        """
        Initialize client
        
        Args:
            base_url: Base URL of server (default: Server 1)
        """
        self.base_url = base_url
    
    def set_base_url(self, port: int) -> None:
        """
        Switch to different server
        
        Args:
            port: Port number (8001, 8002, or 8003)
        """
        self.base_url = f"http://localhost:{port}"
    
    def health_check(self) -> Dict[str, Any]:
        """
        Check server health
        
        Returns:
            Server status dict with clock values
        """
        response = requests.get(f"{self.base_url}/health")
        return response.json()
    
    def get_account(self, account_id: str) -> Dict[str, Any]:
        """
        Get account balance
        
        Args:
            account_id: Account identifier (ACC001, etc.)
        
        Returns:
            Account dict with balance and server info
        """
        response = requests.get(f"{self.base_url}/account/{account_id}")
        return response.json()
    
    def perform_transaction(
        self,
        from_account: str,
        to_account: str,
        amount: float
    ) -> Dict[str, Any]:
        """
        Perform financial transaction
        
        Args:
            from_account: Source account ID
            to_account: Destination account ID
            amount: Transaction amount
        
        Returns:
            Transaction result with ID and timestamp
        """
        response = requests.post(
            f"{self.base_url}/transaction",
            json={
                "from_account": from_account,
                "to_account": to_account,
                "amount": amount
            }
        )
        return response.json()
    
    def get_transactions(self) -> Dict[str, Any]:
        """
        Get transaction history
        
        Returns:
            List of all transactions sorted by Lamport timestamp
        """
        response = requests.get(f"{self.base_url}/transactions")
        return response.json()
    
    def trigger_election(self) -> Dict[str, Any]:
        """
        Manually trigger leader election (testing)
        
        Returns:
            Status dict
        """
        response = requests.post(f"{self.base_url}/trigger-election")
        return response.json()


def run_tests():
    """Run comprehensive test scenarios"""
    client = BankingClient()
    
    print("\n" + "="*60)
    print("TEST 1: Health Check (All Servers)")
    print("="*60)
    for port in [8001, 8002, 8003]:
        client.set_base_url(port)
        try:
            data = client.health_check()
            print(f"Server {data['server_id']}: Leader={data['is_leader']}, "
                  f"Clock={data['logical_clock']}, Accts={data['accounts_count']}")
        except Exception as e:
            print(f"Port {port}: Not responding - {e}")
    
    print("\n" + "="*60)
    print("TEST 2: Initial Account Balances")
    print("="*60)
    client.set_base_url(8001)
    for acc in ["ACC001", "ACC002", "ACC003"]:
        data = client.get_account(acc)
        print(f"{acc}: ${data['balance']:.2f} (Server {data['server_id']})")
    
    print("\n" + "="*60)
    print("TEST 3: Perform Transaction")
    print("="*60)
    try:
        result = client.perform_transaction("ACC001", "ACC002", 100)
        print(f"✓ Transaction {result['transaction_id']}: "
              f"${result['amount']} transferred")
        print(f"  Status: {result['status']}, Lamport Clock: {result['timestamp']}")
    except Exception as e:
        print(f"✗ Error: {e}")
    
    print("\n" + "="*60)
    print("TEST 4: Verify Replication (Check All Servers)")
    print("="*60)
    time.sleep(1)  # Wait for replication
    for port in [8001, 8002, 8003]:
        client.set_base_url(port)
        data = client.get_account("ACC001")
        print(f"Server {data['server_id']}: ACC001 = ${data['balance']:.2f}")
    
    print("\n" + "="*60)
    print("TEST 5: Multiple Transactions")
    print("="*60)
    try:
        client.set_base_url(8001)
        t1 = client.perform_transaction("ACC002", "ACC003", 50)
        print(f"✓ Transaction 1: ACC002 -> ACC003, $50 (Clock: {t1['timestamp']})")
        
        t2 = client.perform_transaction("ACC003", "ACC001", 25)
        print(f"✓ Transaction 2: ACC003 -> ACC001, $25 (Clock: {t2['timestamp']})")
    except Exception as e:
        print(f"✗ Error: {e}")
    
    print("\n" + "="*60)
    print("TEST 6: Transaction History")
    print("="*60)
    client.set_base_url(8001)
    data = client.get_transactions()
    if data['transactions']:
        print("Transaction Log (sorted by Lamport clock):")
        for txn in data['transactions']:
            print(f"  Clock:{txn['timestamp']:3d} | {txn['from_account']} -> "
                  f"{txn['to_account']}: ${txn['amount']:6.2f}")
    else:
        print("No transactions yet")
    
    print("\n✓ Tests completed!\n")


if __name__ == "__main__":
    print("Waiting for servers to start...")
    time.sleep(2)
    run_tests()
