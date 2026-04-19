# Intelligent Adaptive Multipath Data Transmission System

A research-level Python system that simulates advanced multipath communication, featuring real-time analytics, optimization, and AI-driven path selection.

## 🚀 Features
- **3+ Simulated Paths**: Real-world network simulation (Latency, Jitter, Packet Loss).
- **Intelligent Decision Engine**: Adaptive scoring system:
  `score = 1 / (α * Latency + β * Loss + γ * Jitter)`
- **AI-Enhanced Prdiction**: Uses Linear Regression to predict the next RTT based on historical data.
- **Asynchronous Execution**: Fully powered by `asyncio` for non-blocking I/O.
- **Advanced Analytics**: Automated post-simulation processing using Pandas and Seaborn.
- **Comparative Analysis**: Includes Round Robin, Random, and Adaptive schedulers.

## 📂 Project Structure
- `src/models.py`: Core data structures and Packet schemas.
- `src/sender.py`: The data transmitter and simulation engine.
- `src/receiver.py`: Multi-path sink and feedback generator.
- `src/decision_engine.py`: Intelligent scheduling algorithms.
- `src/analyzer.py`: Statistics and Visualization engine.
- `src/logger.py`: Async CSV logging utility.
- `config.json`: Network path parameters.
- `run_simulation.py`: The entry point script.

## ⚙️ Installation
```bash
pip install pandas matplotlib seaborn scikit-learn aiofiles
```

## 🏃 How to Run
1. **Initialize the Simulation**:
   ```bash
   python run_simulation.py
   ```
   This will run three scenarios (Round Robin, Random, Adaptive) sequentially.

2. **Check Results**:
   - Logs are stored in `logs/`.
   - Visual comparison plots are generated in `plots/`.

## 📊 Analytics & Visualizations
The system generates:
- **PDR Comparison**: Reliability check for each algorithm.
- **Latency Timeline**: Real-time performance tracking.
- **Load Distribution**: Visualization of traffic spread across paths.
- **Heatmaps**: Path performance correlation.

## 🧪 Simulation Parameters
Modify `config.json` to change:
- **Throughput/Bandwidth** limits.
- **Latency** (10ms to 500ms).
- **Packet Loss Probability** (up to 5%).
- **Jitter** (Variation in delay).
