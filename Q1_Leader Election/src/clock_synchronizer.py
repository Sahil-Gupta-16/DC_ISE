# src/clock_synchronizer.py
# Berkeley Clock Synchronization - synchronizes physical clocks across servers

import time
import random
from typing import List, Dict
from src.types import ClockSyncRequest, ClockSyncResponse


class ClockSynchronizer:
    """
    Berkeley Algorithm for Clock Synchronization
    
    Purpose:
    - Master (leader) collects time from all slaves
    - Calculates average offset and sends adjustment
    - All servers synchronize physical clocks
    
    Why needed?
    - Prevents false timeout detection (heartbeat > timeout)
    - Ensures clock monotonicity (time never goes backward)
    - Coordinates timeout windows across cluster
    - Works even if some clocks drift faster/slower
    
    Process:
    1. Master sends sync request to all slaves
    2. Slaves respond with their current time
    3. Master calculates: avg_offset = average(slave_times - master_time)
    4. Master broadcasts adjustment to all slaves
    5. Slaves apply adjustment: new_time = old_time + adjustment
    """
    
    def __init__(self, initial_time: float = None):
        """
        Initialize clock synchronizer
        
        Args:
            initial_time: Initial physical clock (defaults to current system time)
        """
        self.physical_clock = initial_time or time.time()
        self.sync_requests: Dict[str, ClockSyncRequest] = {}
        self.drift_factor = 1.0
    
    def get_time(self) -> float:
        """
        Get current physical time (simulates system clock with realistic drift)
        
        Simulates:
        - Clock oscillators drift at different rates
        - Environmental factors (temperature, aging)
        - Hardware variability
        
        Returns:
            Current time in seconds with ±50ms drift applied
        """
        # Realistic clock drift: ±50ms variation
        drift = random.uniform(-0.05, 0.05)
        return self.physical_clock + drift
    
    def adjust_clock(self, adjustment: float) -> None:
        """
        Adjust physical clock by specified amount
        
        Called when:
        - Receiving master's synchronization adjustment
        - Recovering from detected clock skew
        
        Args:
            adjustment: Amount to adjust in seconds (can be negative)
        
        Example:
            Current time: 1000.5
            Adjustment: +0.1
            New time: 1000.6
        """
        self.physical_clock += adjustment
        print(f"[CLOCK] Adjusted by {adjustment*1000:.2f}ms. New time: {self.physical_clock}")
    
    def create_sync_request(self, request_id: str, sender_id: int) -> ClockSyncRequest:
        """
        Create clock synchronization request (sent by master)
        
        This is T1 (send time) in Berkeley algorithm
        
        Args:
            request_id: Unique request identifier
            sender_id: Master server ID
        
        Returns:
            ClockSyncRequest with master's current time
        """
        request = ClockSyncRequest(
            sender_id=sender_id,
            sender_time=self.get_time(),
            request_id=request_id
        )
        self.sync_requests[request_id] = request
        return request
    
    def create_sync_response(self, request: ClockSyncRequest, receiver_id: int) -> ClockSyncResponse:
        """
        Create response to sync request (sent by slave)
        
        Timeline:
        - T1: Master sends request (request.sender_time)
        - T2: Slave receives (implicit, used for RTT calc)
        - T3: Slave responds with receiver_time (current slave time)
        - T4: Master receives response (implicit in master code)
        
        Args:
            request: Original ClockSyncRequest
            receiver_id: Slave server ID
        
        Returns:
            ClockSyncResponse with slave's current time
        """
        return ClockSyncResponse(
            receiver_id=receiver_id,
            receiver_time=self.get_time(),
            sender_time=request.sender_time,
            request_id=request.request_id
        )
    
    def process_response(self, response: ClockSyncResponse, receive_time: float) -> float:
        """
        Calculate round-trip delay and clock adjustment
        
        Berkeley formula:
        - RTT = (T4 - T1) - (T3 - T2)
        - Actual master time = T3 + (RTT / 2)
        - Adjustment = master_time - T4
        
        Args:
            response: ClockSyncResponse from slave
            receive_time: T4 (when master received response)
        
        Returns:
            Adjustment amount in seconds (can be ±)
        
        Example:
            T1 (send):    100.0
            T3 (receive): 100.2
            T4 (receive): 100.3
            RTT = (100.3 - 100.0) - (100.2 - 100.1) = 0.2s
            Delay = 0.1s
            Master corrected time = 100.2 + 0.1 = 100.3
            Adjustment = 100.3 - 100.3 = 0.0
        """
        delay = (receive_time - response.sender_time) / 2
        master_time = response.receiver_time + delay
        adjustment = master_time - receive_time
        
        print(f"[SYNC] Round-trip: {(receive_time - response.sender_time)*1000:.2f}ms, "
              f"Adjustment: {adjustment*1000:.2f}ms")
        return adjustment
    
    def calculate_master_adjustment(self, responses: List[ClockSyncResponse]) -> float:
        """
        Berkeley Master: Calculate average time offset from all slaves
        
        Algorithm:
        1. For each slave response, calculate: offset = slave_time - master_time
        2. Calculate average offset across all slaves
        3. Return average (broadcast to all slaves)
        
        Args:
            responses: List of ClockSyncResponse objects
        
        Returns:
            Average offset to broadcast (in seconds)
        
        Why average?
        - Resistant to outliers (one fast/slow clock won't skew all)
        - Works better with Byzantine/faulty clocks
        - Minimizes total adjustment needed
        """
        if not responses:
            return 0
        
        offsets = [r.receiver_time - r.sender_time for r in responses]
        avg_offset = sum(offsets) / len(offsets)
        
        print(f"[SYNC] Master calculated avg offset: {avg_offset*1000:.2f}ms")
        return avg_offset
