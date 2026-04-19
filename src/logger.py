import csv
import os
import aiofiles
import asyncio
from typing import List
from src.models import TransmissionRecord

class AsyncLogger:
    def __init__(self, filename: str):
        self.filename = filename
        self.queue = asyncio.Queue()
        self.header = [
            "chunk_id", "path_id", "send_time", "receive_time", 
            "latency", "status", "path_score", "algorithm",
            "retransmission_count"
        ]
        self._ensure_file()

    def _ensure_file(self):
        if not os.path.exists(self.filename):
            os.makedirs(os.path.dirname(self.filename), exist_ok=True)
            with open(self.filename, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(self.header)

    async def log(self, record: TransmissionRecord):
        await self.queue.put(record)

    async def start(self):
        try:
            while True:
                record = await self.queue.get()
                async with aiofiles.open(self.filename, mode='a', newline='') as f:
                    await f.write(','.join(map(str, [
                        record.chunk_id, record.path_id, record.send_time,
                        record.receive_time, record.latency, record.status,
                        record.path_score, record.algorithm,
                        record.retransmission_count
                    ])) + '\n')
                self.queue.task_done()
        except asyncio.CancelledError:
            # Drain residual queue items before exiting
            while not self.queue.empty():
                try:
                    record = self.queue.get_nowait()
                    with open(self.filename, 'a', newline='') as f:
                        f.write(','.join(map(str, [
                            record.chunk_id, record.path_id, record.send_time,
                            record.receive_time, record.latency, record.status,
                            record.path_score, record.algorithm,
                            record.retransmission_count
                        ])) + '\n')
                    self.queue.task_done()
                except asyncio.QueueEmpty:
                    break
            raise
