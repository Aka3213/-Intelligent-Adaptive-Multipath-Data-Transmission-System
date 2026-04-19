import random
import abc
import time
from typing import List, Dict
from src.models import PathConfig, PathMetrics
import numpy as np
from sklearn.linear_model import LinearRegression

class BaseScheduler(abc.ABC):
    def __init__(self, paths: List[PathConfig]):
        self.paths = paths
        self.algorithm_name = "Base"

    @abc.abstractmethod
    def select_path(self, metrics: Dict[int, PathMetrics]) -> (PathConfig, float):
        pass

class RoundRobinScheduler(BaseScheduler):
    def __init__(self, paths: List[PathConfig]):
        super().__init__(paths)
        self.current_idx = 0
        self.algorithm_name = "RoundRobin"

    def select_path(self, metrics: Dict[int, PathMetrics]) -> (PathConfig, float):
        path = self.paths[self.current_idx]
        self.current_idx = (self.current_idx + 1) % len(self.paths)
        return path, 1.0

class RandomScheduler(BaseScheduler):
    def __init__(self, paths: List[PathConfig]):
        super().__init__(paths)
        self.algorithm_name = "Random"

    def select_path(self, metrics: Dict[int, PathMetrics]) -> (PathConfig, float):
        path = random.choice(self.paths)
        return path, 1.0

class AdaptiveScheduler(BaseScheduler):
    def __init__(self, paths: List[PathConfig], alpha=0.4, beta=0.3, gamma=0.2, delta=0.1):
        super().__init__(paths)
        self.alpha = alpha   # Latency weight
        self.beta = beta    # Loss weight
        self.gamma = gamma   # Jitter weight
        self.delta = delta   # Stability weight
        self.algorithm_name = "Adaptive"
        self.history: Dict[int, List[float]] = {p.id: [] for p in paths}
        self.models: Dict[int, LinearRegression] = {p.id: LinearRegression() for p in paths}

    def select_path(self, metrics: Dict[int, PathMetrics]) -> (PathConfig, float):
        best_path = None
        highest_score = -1.0
        
        for path in self.paths:
            m = metrics.get(path.id)
            if not m:
                # Initial exploration score
                score = 1.0 / (path.latency_ms / 10.0 + 1)
            else:
                # 1. Predictive Enhancement with Feature Engineering
                predicted_rtt = self._predict_rtt(path.id, m.rtt)
                
                # 2. Balanced Scoring Formula (Production MPTCP-style)
                # Normalize values
                norm_latency = predicted_rtt / 500.0  # Normalized to 500ms scale
                norm_loss = m.loss_rate
                norm_jitter = m.jitter / 50.0 # Normalized to 50ms jitter
                norm_stability = 1.0 / (m.stability_score + 1e-6)
                
                denominator = (self.alpha * norm_latency + 
                               self.beta * norm_loss + 
                               self.gamma * norm_jitter +
                               self.delta * norm_stability)
                
                score = 1.0 / (denominator + 1e-6)

            if score > highest_score:
                highest_score = score
                best_path = path

        return best_path, highest_score

    def _predict_rtt(self, path_id: int, current_rtt: float) -> float:
        self.history[path_id].append(current_rtt)
        if len(self.history[path_id]) > 15:
            self.history[path_id].pop(0)
            
        if len(self.history[path_id]) < 8:
            return current_rtt
            
        # Feature Engineering: Use indices + moving averages as features
        X = np.array(range(len(self.history[path_id]))).reshape(-1, 1)
        # Add simple trend feature
        y = np.array(self.history[path_id])
        
        self.models[path_id].fit(X, y)
        next_idx = np.array([[len(self.history[path_id])]])
        prediction = self.models[path_id].predict(next_idx)[0]
        
        # Dampen prediction to avoid wild swings
        dampened_pred = 0.7 * current_rtt + 0.3 * prediction
        return max(1.0, dampened_pred)
