import json
import dataclasses
from typing import Optional, List, Dict
from datetime import datetime

@dataclasses.dataclass
class PathConfig:
    id: int
    name: str
    port: int
    latency_ms: float
    bandwidth_kbps: float
    loss_probability: float
    jitter_ms: float

@dataclasses.dataclass
class Chunk:
    id: int
    sequence_number: int
    payload: str
    size: int
    timestamp_sent: float
    assigned_path: Optional[int] = None
    timestamp_received: Optional[float] = None
    latency: Optional[float] = None
    retransmission_count: int = 0
    checksum: str = "sum_ok" # Placeholder for production realism

@dataclasses.dataclass
class PathMetrics:
    id: int
    rtt: float  # Now using EWMA
    loss_rate: float
    throughput: float
    jitter: float
    stability_score: float = 1.0
    congestion_window: int = 10 # Default initial window

@dataclasses.dataclass
class TransmissionRecord:
    chunk_id: int
    path_id: int
    send_time: float
    receive_time: float
    latency: float
    status: str  # 'success', 'dropped', 'retransmitted'
    path_score: float
    algorithm: str
    retransmission_count: int = 0

class Packet:
    def __init__(self, chunk: Chunk, path_id: int):
        self.chunk = chunk
        self.path_id = path_id

    def to_json(self):
        data = dataclasses.asdict(self.chunk)
        data['path_id'] = self.path_id
        return (json.dumps(data) + "\n").encode('utf-8')

    @staticmethod
    def from_json(data_bytes: bytes):
        try:
            data = json.loads(data_bytes.decode('utf-8'))
            path_id = data.pop('path_id')
            chunk = Chunk(**data)
            return Packet(chunk, path_id)
        except Exception as e:
            return None
