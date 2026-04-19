import asyncio
import json
import os
import sys
from src.models import PathConfig
from src.sender import Sender
from src.receiver import Receiver
from src.decision_engine import RoundRobinScheduler, RandomScheduler, AdaptiveScheduler
from src.logger import AsyncLogger
from src.analyzer import AnalyticsEngine

async def run_scenario(scenario_name, scheduler_class, config_data):
    print(f"\n" + "="*50)
    print(f">>> STARTING SCENARIO: {scenario_name} <<<")
    print("="*50)
    
    paths = [PathConfig(**p) for p in config_data['paths']]
    log_file = f"logs/transmission_{scenario_name.lower()}.csv"
    
    # Ensure logs directory exists
    os.makedirs('logs', exist_ok=True)
    
    # Remove old log if exists
    if os.path.exists(log_file):
        try:
            os.remove(log_file)
        except Exception as e:
            print(f"Warning: Could not remove old log {log_file}: {e}")
        
    logger = AsyncLogger(log_file)
    logger_task = asyncio.create_task(logger.start())
    
    receiver = Receiver(config_data['paths'])
    scheduler = scheduler_class(paths)
    
    sender = Sender(paths, scheduler, logger)
    
    # Start Receiver in background
    receiver_task = asyncio.create_task(receiver.run())
    await asyncio.sleep(2) # Give receiver time to bind to ports
    
    # Start Sender
    try:
        await sender.run(config_data['simulation']['total_chunks'])
    except Exception as e:
        print(f"\n[!] SENDER FATAL ERROR in {scenario_name}: {e}")
    
    # Wait for logs to flush
    print(f"[{scenario_name}] Waiting for logging queue to drain...")
    try:
        await asyncio.wait_for(logger.queue.join(), timeout=10.0)
    except asyncio.TimeoutError:
        print(f"[{scenario_name}] Warning: Logger queue join timed out")
    
    # Cleanup
    print(f"[{scenario_name}] Shutting down components...")
    sender.is_running = False
    await sender.cleanup()
    
    receiver.stop()
    receiver_task.cancel()
    logger_task.cancel()
    
    await asyncio.gather(receiver_task, logger_task, return_exceptions=True)
    print(f"[{scenario_name}] Scenario finished.")

def main():
    # Load Config
    try:
        with open('config.json', 'r') as f:
            config_data = json.load(f)
    except Exception as e:
        print(f"Failed to load config.json: {e}")
        return

    # Run Scenarios
    for name, sc_class in [
        ("RoundRobin", RoundRobinScheduler),
        ("Random", RandomScheduler),
        ("Adaptive", AdaptiveScheduler)
    ]:
        try:
            asyncio.run(run_scenario(name, sc_class, config_data))
        except Exception as e:
            print(f"CRITICAL: Scenario {name} failed with unhandled exception: {e}")
            # Continue to next scenario if possible
    
    print("\n" + "="*50)
    print("ALL SIMULATIONS COMPLETE. STARTING ANALYTICS ENGINE...")
    print("="*50)
    
    # Run Analytics
    try:
        analyzer = AnalyticsEngine('logs', 'plots')
        analyzer.analyze_all()
        print("\n[✔] System Execution Finished Successfully.")
        print("[✔] Visualizations are ready in the 'plots/' directory.")
    except Exception as e:
        print(f"\n[✘] Analytics Engine Failed: {e}")

if __name__ == "__main__":
    main()
