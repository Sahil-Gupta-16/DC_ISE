# src/lamport_clock.py
# Lamport Clock - ensures causal ordering of events across distributed system

class LamportClock:
    """
    Lamport Logical Clock Implementation
    
    Guarantees: If event A happens before event B, then L(A) < L(B)
    
    Used for:
    - Total ordering of transactions across all servers
    - Detecting causal relationships between events
    - Preventing concurrent transaction conflicts
    
    Why for Banking?
    - Ensures transaction atomicity (all or nothing)
    - Prevents double-spend attacks
    - Works even if physical clocks drift
    - Lightweight (single integer per transaction)
    """
    
    def __init__(self, initial_value: int = 0):
        """
        Initialize Lamport clock
        
        Args:
            initial_value: Starting clock value (default: 0)
        """
        self.clock = initial_value
    
    def increment(self) -> int:
        """
        Increment clock for local event
        
        Called when:
        - Creating a transaction
        - Sending a message
        - Processing any local event
        
        Returns:
            New (incremented) clock value
        """
        self.clock += 1
        return self.clock
    
    def update(self, received_timestamp: int) -> int:
        """
        Update clock based on received message timestamp
        Ensures causal ordering: if A -> B, then L(A) < L(B)
        
        Algorithm:
        1. Take maximum of current clock and received timestamp
        2. Add 1 to ensure monotonic increase
        3. Return new value
        
        Args:
            received_timestamp: Timestamp from received message
        
        Returns:
            New clock value after update
        
        Example:
            Local clock: 5
            Received timestamp: 3
            New clock: max(5, 3) + 1 = 6 ✓ Correct ordering
            
            Local clock: 2
            Received timestamp: 7
            New clock: max(2, 7) + 1 = 8 ✓ Respects causality
        """
        self.clock = max(self.clock, received_timestamp) + 1
        return self.clock
    
    def get_value(self) -> int:
        """
        Get current clock value without incrementing
        
        Used for:
        - Reading current timestamp
        - Logging/monitoring
        - Debugging
        
        Returns:
            Current clock value
        """
        return self.clock
    
    def set_value(self, value: int) -> None:
        """
        Set clock value to specific value
        
        Used for:
        - Synchronization after leader election
        - Testing/debugging
        - Recovery from network partitions
        
        Args:
            value: Clock value to set
        """
        self.clock = value
    
    def reset(self) -> None:
        """
        Reset clock to zero (for testing only)
        
        NEVER use in production!
        """
        self.clock = 0
