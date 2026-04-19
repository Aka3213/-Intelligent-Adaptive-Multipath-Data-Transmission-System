import asyncio
import time
import random
import json
from typing import List, Dict, Set
from src.models import Chunk, Packet, PathConfig, PathMetrics, TransmissionRecord
from src.decision_engine import BaseScheduler
from src.logger import AsyncLogger
from src.network_sim import NetworkSimulator

class Sender:
    def __init__(self, path_configs: List[PathConfig], scheduler: BaseScheduler, logger: AsyncLogger):
        self.paths = path_configs
        self.scheduler = scheduler
        self.logger = logger
        self.metrics: Dict[int, PathMetrics] = {p.id: PathMetrics(p.id, p.latency_ms, 0.0, 0.0, 0.0) for p in path_configs}
        
        # Connections and Synchronization
        self.connections = {}
        self.locks: Dict[int, asyncio.Lock] = {p.id: asyncio.Lock() for p in path_configs}
        
        # Reliability Management
        self.unacked_chunks: Set[int] = set()
        self.retransmission_queue = asyncio.Queue()
        self.is_running = True
        self.max_retries = 3
        self.rto_base = 1.0 # Base Retransmission Timeout in seconds

    async def connect_all(self):
        for path in self.paths:
            try:
                reader, writer = await asyncio.open_connection('127.0.0.1', path.port)
                self.connections[path.id] = (reader, writer)
            except Exception as e:
                # print(f"Connection failed for {path.name} on port {path.port}: {e}")
                pass

    async def send_chunk(self, chunk_id: int, sequence: int, data: str, retry_count: int = 0):
        # 1. Select Path using Decision Engine
        path, score = self.scheduler.select_path(self.metrics)
        
        # 2. Physics Simulation (Latency/Jitter/Loss)
        if NetworkSimulator.should_drop(path):
            # Packet Drop Simulation
            await self._log_event(chunk_id, path, score, 'dropped', 0, retry_count)
            # Reschedule for retransmission
            await self.retransmission_queue.put((chunk_id, sequence, data, retry_count + 1))
            return

        # Apply simulated latency delay
        effective_lat_ms = await NetworkSimulator.simulate_path(path)
        
        # 3. Protocol Transmission
        chunk = Chunk(
            id=chunk_id,
            sequence_number=sequence,
            payload=data,
            size=len(data),
            timestamp_sent=time.time(),
            assigned_path=path.id,
            retransmission_count=retry_count
        )
        packet = Packet(chunk, path.id)
        
        conn = self.connections.get(path.id)
        if not conn:
            return

        reader, writer = conn
        
        # --- CRITICAL FIX: Synchronized Access to Reader/Writer ---
        async with self.locks[path.id]:
            try:
                writer.write(packet.to_json())
                await writer.drain()
                
                # Wait for ACK with Path-Specific Timeout
                timeout = max(0.5, (self.metrics[path.id].rtt * 2.0) / 1000.0)
                ack_data = await asyncio.wait_for(reader.readline(), timeout=timeout)
                
                if ack_data:
                    feedback = json.loads(ack_data.decode('utf-8'))
                    latency_ms = feedback['latency']
                    
                    await self._log_event(chunk_id, path, score, 'success', latency_ms, retry_count)
                    self._update_metrics(path.id, latency_ms, False)
                else:
                    raise ConnectionError("Connection closed")
                    
            except (asyncio.TimeoutError, ConnectionError, Exception) as e:
                # Timeout or Socket Error -> Retransmission
                await self._log_event(chunk_id, path, score, 'timeout', 0, retry_count)
                self._update_metrics(path.id, 0, True) # Record a loss event
                await self.retransmission_queue.put((chunk_id, sequence, data, retry_count + 1))

    def _update_metrics(self, path_id: int, latency: float, was_lost: bool):
        m = self.metrics[path_id]
        ewma_alpha = 0.2
        
        if was_lost:
            # Increase loss rate projection
            m.loss_rate = m.loss_rate * (1 - ewma_alpha) + 1.0 * ewma_alpha
            m.stability_score *= 0.8 # Penalty
        else:
            # Update RTT with EWMA
            old_rtt = m.rtt
            m.rtt = m.rtt * (1 - ewma_alpha) + latency * ewma_alpha
            
            # Update Stability (Variation in RTT)
            variation = abs(m.rtt - old_rtt)
            m.stability_score = m.stability_score * (1 - ewma_alpha) + (1.0 / (variation + 1)) * ewma_alpha
            
            # Decay loss rate
            m.loss_rate = m.loss_rate * (1 - ewma_alpha)

    async def _log_event(self, cid, path, score, status, lat, retry):
        record = TransmissionRecord(
            chunk_id=cid,
            path_id=path.id,
            send_time=time.time(),
            receive_time=time.time() + (lat/1000.0),
            latency=lat,
            status=status,
            path_score=score,
            algorithm=self.scheduler.algorithm_name,
            retransmission_count=retry
        )
        await self.logger.log(record)

    async def retransmission_worker(self):
        while self.is_running:
            try:
                chunk_data = await self.retransmission_queue.get()
                cid, seq, data, retries = chunk_data
                if retries <= self.max_retries:
                    # Exponential backoff simulation
                    await asyncio.sleep(0.1 * (2 ** retries))
                    asyncio.create_task(self.send_chunk(cid, seq, data, retries))
                self.retransmission_queue.task_done()
            except asyncio.CancelledError:
                break

    async def run(self, total_chunks: int):
        await self.connect_all()
        # Start retransmission worker
        worker_task = asyncio.create_task(self.retransmission_worker())
        
        tasks = []
        for i in range(total_chunks):
            tasks.append(asyncio.create_task(self.send_chunk(i, i, "DATA_PAYLOAD_STRING_V2")))
            await asyncio.sleep(0.01) # Spread out initial load
        
        await asyncio.gather(*tasks)
        
        # Wait for all retransmissions to settle
        # (Simplified: wait a bit or join the queue)
        # await self.retransmission_queue.join()
        await asyncio.sleep(2)
        
        self.is_running = False
        worker_task.cancel()

    async def cleanup(self):
        for pid, conn in self.connections.items():
            _, writer = conn
            writer.close()
            try:
                await writer.wait_closed()
            except:
                pass
