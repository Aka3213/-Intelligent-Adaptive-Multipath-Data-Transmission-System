import asyncio
import json
import time
import heapq
from typing import Dict, List, Optional
from src.models import Chunk, Packet, PathMetrics

class Receiver:
    def __init__(self, path_configs: List[Dict]):
        self.path_configs = path_configs
        self.received_chunks: Dict[int, Chunk] = {}
        self.path_performance: Dict[int, List[float]] = {p['id']: [] for p in path_configs}
        
        # Reassembly Buffer logic
        self.reassembly_buffer = [] # Min-heap for (sequence_number, chunk)
        self.next_expected_seq = 0
        self.final_stream = [] # Simulates the consumed data
        
        self.is_running = True

    async def start_path_server(self, port: int, path_id: int):
        try:
            server = await asyncio.start_server(
                lambda r, w: self.handle_client(r, w, path_id), 
                '127.0.0.1', port
            )
            async with server:
                await server.serve_forever()
        except Exception as e:
            # print(f"Server on port {port} failed: {e}")
            pass

    async def handle_client(self, reader, writer, path_id):
        try:
            while self.is_running:
                data = await reader.readline()
                if not data:
                    break
                
                packet = Packet.from_json(data)
                if not packet:
                    continue

                chunk = packet.chunk
                chunk.timestamp_received = time.time()
                chunk.latency = (chunk.timestamp_received - chunk.timestamp_sent) * 1000.0
                
                # Check for duplicates (could happen due to retransmissions)
                if chunk.sequence_number in self.received_chunks:
                    # Still send ACK but don't re-buffer
                    await self._send_ack(writer, chunk.id, path_id, chunk.latency)
                    continue

                self.received_chunks[chunk.sequence_number] = chunk
                self.path_performance[path_id].append(chunk.latency)
                
                # Add to reassembly buffer
                heapq.heappush(self.reassembly_buffer, (chunk.sequence_number, chunk))
                self._process_reassembly()

                # Simulate ACK/Feedback
                await self._send_ack(writer, chunk.id, path_id, chunk.latency)
                
        except (asyncio.CancelledError, ConnectionResetError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except:
                pass

    async def _send_ack(self, writer, chunk_id, path_id, latency):
        feedback = {
            "type": "ACK",
            "chunk_id": chunk_id,
            "path_id": path_id,
            "latency": latency,
            "next_expected": self.next_expected_seq
        }
        writer.write((json.dumps(feedback) + "\n").encode('utf-8'))
        await writer.drain()

    def _process_reassembly(self):
        """
        Extracts chunks from the heap that match the sequence.
        """
        while self.reassembly_buffer and self.reassembly_buffer[0][0] == self.next_expected_seq:
            seq, chunk = heapq.heappop(self.reassembly_buffer)
            self.final_stream.append(chunk)
            self.next_expected_seq += 1

    async def get_path_metrics(self) -> Dict[int, PathMetrics]:
        metrics = {}
        for p in self.path_configs:
            pid = p['id']
            latencies = self.path_performance[pid]
            if not latencies:
                metrics[pid] = PathMetrics(pid, p['latency_ms'], 0.0, 0.0, 0.0)
            else:
                # EWMA-like smoothing for RTT
                avg_latency = sum(latencies[-10:]) / len(latencies[-10:])
                jitter = 0
                if len(latencies) > 1:
                    jitter = sum(abs(latencies[i] - latencies[i-1]) for i in range(1, len(latencies))) / (len(latencies)-1)
                
                metrics[pid] = PathMetrics(
                    id=pid,
                    rtt=avg_latency,
                    loss_rate=0.0, # Will be computed by sender
                    throughput=len(latencies) * 1024 / 1024,
                    jitter=jitter
                )
        return metrics

    async def run(self):
        tasks = []
        for p in self.path_configs:
            tasks.append(self.start_path_server(p['port'], p['id']))
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            pass

    def stop(self):
        self.is_running = False
