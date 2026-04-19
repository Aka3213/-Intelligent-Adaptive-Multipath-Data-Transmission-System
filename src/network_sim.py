import asyncio
import random
import time
from src.models import PathConfig

class NetworkSimulator:
    """
    Decouples network physics (latency, jitter, loss) from protocol logic.
    Provides a more realistic way to simulate path characteristics.
    """
    
    @staticmethod
    async def simulate_path(path: PathConfig):
        """
        Calculates and applies the physical constraints of the path.
        Returns the effective latency applied.
        """
        # 1. Jitter simulation (Normal distribution around latency_ms)
        jitter = random.gauss(0, path.jitter_ms)
        effective_latency = path.latency_ms + jitter
        
        # Ensure we don't have negative latency
        delay_sec = max(0.001, effective_latency / 1000.0)
        
        # 2. Latency delay
        await asyncio.sleep(delay_sec)
        
        return effective_latency

    @staticmethod
    def should_drop(path: PathConfig) -> bool:
        """
        Determines if a packet should be dropped based on loss probability.
        """
        # Simulate bursty loss or random independent loss
        return random.random() < path.loss_probability

    @staticmethod
    def get_transmission_delay(bandwidth_kbps: float, size_bytes: int) -> float:
        """
        Simulates the time it takes to serialize data onto the wire.
        """
        if bandwidth_kbps <= 0:
            return 0.1 # Minimal delay for slow paths
        
        bits = size_bytes * 8
        delay = bits / (bandwidth_kbps * 1000.0)
        return delay
