import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import os
import numpy as np

class AnalyticsEngine:
    def __init__(self, log_dir: str, plot_dir: str):
        self.log_dir = log_dir
        self.plot_dir = plot_dir
        os.makedirs(plot_dir, exist_ok=True)
        sns.set_theme(style="whitegrid")

    def analyze_all(self):
        log_files = [f for f in os.listdir(self.log_dir) if f.endswith('.csv')]
        all_data = []

        for f in log_files:
            try:
                df = pd.read_csv(os.path.join(self.log_dir, f))
                if not df.empty:
                    all_data.append(df)
            except Exception as e:
                print(f"Skipping {f} due to error: {e}")

        if not all_data:
            print("No valid data to analyze.")
            return

        df_full = pd.concat(all_data, ignore_index=True)
        
        # 1. Packet Delivery Ratio (Reliability)
        self._plot_pdr(df_full)
        
        # 2. Latency Heatmap
        self._plot_latency_heatmap(df_full)
        
        # 3. Path Usage Over Time (Stacked Area)
        self._plot_path_utilization(df_full)
        
        # 4. Retransmission Overhead
        self._plot_retransmission_impact(df_full)
        
        # 5. Stability Tracking (Jitter)
        self._plot_stability(df_full)
        
        print(f"Advanced Analytics completed. Plots saved in {self.plot_dir}")

    def _plot_pdr(self, df):
        plt.figure(figsize=(10, 6))
        # Group by algorithm and calculate success rate
        pdr = df.groupby('algorithm')['status'].apply(
            lambda x: (x == 'success').mean() * 100
        ).reset_index(name='PDR')
        
        sns.barplot(data=pdr, x='algorithm', y='PDR', hue='algorithm', palette='magma', legend=False)
        plt.title('Reliability Index: Packet Delivery Ratio (%)')
        plt.ylim(0, 105)
        plt.savefig(os.path.join(self.plot_dir, 'v2_pdr_comparison.png'))
        plt.close()

    def _plot_path_utilization(self, df):
        plt.figure(figsize=(12, 6))
        # Focus on Adaptive algorithm for utilization analysis
        adaptive_df = df[df['algorithm'] == 'Adaptive'].copy()
        if adaptive_df.empty: return
        
        # Bin by chunk sequence chunks (windows of 20)
        adaptive_df['window'] = (adaptive_df['chunk_id'] // 20) * 20
        pivot = adaptive_df.groupby(['window', 'path_id']).size().unstack(fill_value=0)
        
        pivot.plot(kind='area', stacked=True, alpha=0.7)
        plt.title('Adaptive Path Utilization Over Time')
        plt.ylabel('Chunks per Window')
        plt.xlabel('Chunk Sequence Number')
        plt.legend(title='Path ID')
        plt.savefig(os.path.join(self.plot_dir, 'v2_path_utilization.png'))
        plt.close()

    def _plot_latency_heatmap(self, df):
        plt.figure(figsize=(10, 8))
        pivot = df[df['status'] == 'success'].pivot_table(
            index='path_id', columns='algorithm', values='latency', aggfunc='mean'
        )
        sns.heatmap(pivot, annot=True, cmap='RdYlGn_r', fmt='.1f')
        plt.title('Average Path Latency (ms) by Algorithm')
        plt.savefig(os.path.join(self.plot_dir, 'v2_latency_heatmap.png'))
        plt.close()

    def _plot_retransmission_impact(self, df):
        plt.figure(figsize=(10, 6))
        retry_counts = df.groupby('algorithm')['retransmission_count'].mean().reset_index()
        sns.barplot(data=retry_counts, x='algorithm', y='retransmission_count', hue='algorithm', palette='coolwarm', legend=False)
        plt.title('Average Retransmission Overhead per Chunk')
        plt.ylabel('Retry Count')
        plt.savefig(os.path.join(self.plot_dir, 'v2_retransmission_overhead.png'))
        plt.close()

    def _plot_stability(self, df):
        plt.figure(figsize=(12, 6))
        success_df = df[df['status'] == 'success'].copy()
        # Calculate Rolling Jitter
        success_df['r_jitter'] = success_df.groupby(['algorithm', 'path_id'])['latency'].diff().abs()
        
        sns.boxplot(data=success_df, x='algorithm', y='r_jitter', palette='Set2')
        plt.title('Latency Stability Analysis (Jitter Distribution)')
        plt.ylabel('Jitter (ms)')
        plt.savefig(os.path.join(self.plot_dir, 'v2_jitter_stability.png'))
        plt.close()

if __name__ == "__main__":
    analyzer = AnalyticsEngine('logs', 'plots')
    analyzer.analyze_all()
