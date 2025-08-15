#!/usr/bin/env python3
"""
CSV to Prometheus Exporter for Trading Signal Data
Converts signal_strength_COMPREHENSIVE_METRICS.csv to Prometheus metrics format
"""

import csv
import time
import threading
from datetime import datetime
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from prometheus_client import (
    Gauge, Counter, Histogram, Info, CollectorRegistry,
    generate_latest, CONTENT_TYPE_LATEST
)
import argparse
import logging
import os

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class CSVPrometheusExporter:
    def __init__(self, csv_file_path):
        self.csv_file_path = csv_file_path
        self.registry = CollectorRegistry()
        self.setup_metrics()
        self.last_update = 0
        self.data_cache = []

    def setup_metrics(self):
        """Initialize all Prometheus metrics based on CSV structure"""

        # === LATENCY METRICS (Critical Performance Indicators) ===
        self.data_fetch_latency = Histogram(
            'trading_data_fetch_duration_seconds',
            'Time spent fetching market data per stock',
            ['symbol', 'sector'],
            buckets=[0.1, 0.5, 1.0, 1.5, 2.0, 3.0, 5.0],
            registry=self.registry
        )

        self.signal_generation_latency = Histogram(
            'trading_signal_generation_duration_seconds',
            'Time spent generating trading signals',
            ['symbol', 'sector'],
            buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5],
            registry=self.registry
        )

        self.end_to_end_latency = Histogram(
            'trading_end_to_end_duration_seconds',
            'Total processing time per stock analysis',
            ['symbol', 'sector', 'latency_quality'],
            buckets=[0.5, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0],
            registry=self.registry
        )

        # === SIGNAL STRENGTH METRICS ===
        self.signal_strength = Gauge(
            'trading_signal_strength',
            'Current signal strength value (0-1)',
            ['symbol', 'sector', 'signal_type', 'confidence'],
            registry=self.registry
        )

        self.signals_generated = Counter(
            'trading_signals_total',
            'Total number of trading signals generated',
            ['signal_type', 'confidence', 'sector'],
            registry=self.registry
        )

        self.risk_adjusted_signal = Gauge(
            'trading_risk_adjusted_signal',
            'Risk-adjusted signal strength',
            ['symbol', 'sector'],
            registry=self.registry
        )

        # === PORTFOLIO PERFORMANCE METRICS ===
        self.portfolio_return = Gauge(
            'trading_portfolio_return_percent',
            'Current portfolio return percentage',
            registry=self.registry
        )

        self.portfolio_win_rate = Gauge(
            'trading_portfolio_win_rate_percent',
            'Portfolio win rate percentage',
            registry=self.registry
        )

        self.portfolio_drawdown = Gauge(
            'trading_portfolio_drawdown_percent',
            'Maximum portfolio drawdown percentage',
            registry=self.registry
        )

        self.portfolio_total_trades = Gauge(
            'trading_portfolio_total_trades',
            'Total number of portfolio trades',
            registry=self.registry
        )

        # === THROUGHPUT & PERFORMANCE METRICS ===
        self.stocks_per_second = Gauge(
            'trading_throughput_stocks_per_second',
            'Rate of stocks processed per second',
            ['run_id'],
            registry=self.registry
        )

        self.processing_efficiency = Gauge(
            'trading_processing_efficiency_percent',
            'Processing efficiency percentage',
            ['run_id'],
            registry=self.registry
        )

        self.signals_per_second = Gauge(
            'trading_throughput_signals_per_second',
            'Rate of signals generated per second',
            ['run_id'],
            registry=self.registry
        )

        # === TECHNICAL ANALYSIS METRICS ===
        self.z_score = Gauge(
            'trading_z_score',
            'Z-Score technical indicator',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.volume_spike = Gauge(
            'trading_volume_spike_ratio',
            'Volume spike ratio compared to average',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.skewness = Gauge(
            'trading_price_skewness',
            'Price distribution skewness',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.kurtosis = Gauge(
            'trading_price_kurtosis',
            'Price distribution kurtosis',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.adf_p_value = Gauge(
            'trading_adf_p_value',
            'Augmented Dickey-Fuller test p-value',
            ['symbol', 'sector'],
            registry=self.registry
        )

        # === QUALITY & STATUS METRICS ===
        self.latency_quality_score = Gauge(
            'trading_latency_quality_score',
            'Latency quality score (1=Critical, 2=Poor, 3=Good, 4=Excellent)',
            ['symbol', 'sector', 'latency_quality'],
            registry=self.registry
        )

        self.position_status = Gauge(
            'trading_position_status',
            'Current position status (1=LONG, 0=FLAT, -1=SHORT)',
            ['symbol', 'sector'],
            registry=self.registry
        )

        # === MARKET DATA METRICS ===
        self.close_price = Gauge(
            'trading_close_price',
            'Latest close price for symbol',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.volume = Gauge(
            'trading_volume',
            'Trading volume for symbol',
            ['symbol', 'sector'],
            registry=self.registry
        )

        # === COMPONENT CONTRIBUTION METRICS ===
        self.z_contribution = Gauge(
            'trading_z_score_contribution',
            'Z-Score component contribution to final signal',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.volume_contribution = Gauge(
            'trading_volume_contribution',
            'Volume component contribution to final signal',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.skew_contribution = Gauge(
            'trading_skew_contribution',
            'Skewness component contribution to final signal',
            ['symbol', 'sector'],
            registry=self.registry
        )

        self.kurtosis_contribution = Gauge(
            'trading_kurtosis_contribution',
            'Kurtosis component contribution to final signal',
            ['symbol', 'sector'],
            registry=self.registry
        )

        # === SYSTEM INFO ===
        self.system_info = Info(
            'trading_system_info',
            'Trading system information and metadata',
            registry=self.registry
        )

        # === ADVANCED LATENCY METRICS ===
        self.latency_percentiles = {}
        for component in ['data_fetch', 'signal_generation', 'position_update', 'csv_write', 'end_to_end']:
            for percentile in ['min', 'max', 'avg', 'p50', 'p95', 'p99']:
                metric_name = f'trading_latency_{component}_{percentile}_ms'
                self.latency_percentiles[f'{component}_{percentile}'] = Gauge(
                    metric_name,
                    f'{component} latency {percentile} in milliseconds',
                    ['run_id'],
                    registry=self.registry
                )

    def quality_to_score(self, quality_str):
        """Convert quality string to numeric score"""
        quality_map = {
            'Critical': 1,
            'Poor': 2,
            'Good': 3,
            'Excellent': 4,
            'N/A': 0
        }
        return quality_map.get(str(quality_str), 0)

    def position_to_numeric(self, position_str):
        """Convert position status to numeric"""
        position_map = {
            'LONG': 1,
            'FLAT': 0,
            'SHORT': -1
        }
        return position_map.get(str(position_str), 0)

    def safe_float(self, value, default=0.0):
        """Safely convert value to float"""
        try:
            if value in [None, '', 'null', 'NULL']:
                return default
            return float(value)
        except (ValueError, TypeError):
            return default

    def load_and_export_data(self):
        """Load CSV data and update Prometheus metrics"""
        try:
            if not os.path.exists(self.csv_file_path):
                logger.error(f"CSV file not found: {self.csv_file_path}")
                return

            logger.info(f"Loading data from {self.csv_file_path}")

            with open(self.csv_file_path, 'r', encoding='utf-8') as file:
                reader = csv.DictReader(file)
                rows = list(reader)

            logger.info(f"Loaded {len(rows)} records")

            if not rows:
                logger.warning("No data found in CSV file")
                return

            # Clear existing metrics
            self._clear_metrics()

            # Process each row
            processed_count = 0
            for row in rows:
                try:
                    self._process_row(row)
                    processed_count += 1
                except Exception as e:
                    logger.warning(f"Error processing row: {e}")
                    continue

            # Update system info
            self.system_info.info({
                'total_records': str(len(rows)),
                'processed_records': str(processed_count),
                'last_update': datetime.now().isoformat(),
                'data_source': self.csv_file_path,
                'file_size_bytes': str(os.path.getsize(self.csv_file_path))
            })

            self.last_update = time.time()
            logger.info(f"Successfully processed {processed_count}/{len(rows)} records")

        except Exception as e:
            logger.error(f"Error loading data: {e}")
            raise

    def _clear_metrics(self):
        """Clear all metric values before updating"""
        metrics_to_clear = [
            self.signal_strength, self.risk_adjusted_signal,
            self.z_score, self.volume_spike, self.skewness,
            self.kurtosis, self.adf_p_value, self.latency_quality_score,
            self.position_status, self.stocks_per_second,
            self.processing_efficiency, self.signals_per_second,
            self.close_price, self.volume, self.z_contribution,
            self.volume_contribution, self.skew_contribution,
            self.kurtosis_contribution
        ]

        for metric in metrics_to_clear:
            metric.clear()

        # Clear latency percentiles
        for metric in self.latency_percentiles.values():
            metric.clear()

    def _process_row(self, row):
        """Process a single CSV row and update metrics"""
        # Extract common labels with defaults
        symbol = str(row.get('Symbol', 'UNKNOWN'))
        sector = str(row.get('Sector', 'UNKNOWN'))
        signal_type = str(row.get('Signal', 'UNKNOWN'))
        confidence = str(row.get('Confidence', 'UNKNOWN'))
        run_id = str(row.get('Run_ID', 'UNKNOWN'))
        latency_quality = str(row.get('Latency_Quality', 'UNKNOWN'))

        # Update latency histograms (convert ms to seconds)
        data_fetch_ms = self.safe_float(row.get('Data_Fetch_Duration_ms'))
        if data_fetch_ms > 0:
            duration_sec = data_fetch_ms / 1000.0
            self.data_fetch_latency.labels(symbol=symbol, sector=sector).observe(duration_sec)

        signal_gen_ms = self.safe_float(row.get('Signal_Generation_Duration_ms'))
        if signal_gen_ms >= 0:  # Can be 0
            duration_sec = signal_gen_ms / 1000.0
            self.signal_generation_latency.labels(symbol=symbol, sector=sector).observe(duration_sec)

        total_analysis_ms = self.safe_float(row.get('Total_Stock_Analysis_Duration_ms'))
        if total_analysis_ms > 0:
            duration_sec = total_analysis_ms / 1000.0
            self.end_to_end_latency.labels(
                symbol=symbol,
                sector=sector,
                latency_quality=latency_quality
            ).observe(duration_sec)

        # Update signal metrics
        signal_strength_val = self.safe_float(row.get('Signal_Strength'))
        self.signal_strength.labels(
            symbol=symbol,
            sector=sector,
            signal_type=signal_type,
            confidence=confidence
        ).set(signal_strength_val)

        # Increment signal counter
        self.signals_generated.labels(
            signal_type=signal_type,
            confidence=confidence,
            sector=sector
        ).inc()

        # Update technical indicators
        self.z_score.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Z_Score')))

        self.volume_spike.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Volume_Spike')))

        self.skewness.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Skewness')))

        self.kurtosis.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Kurtosis')))

        self.adf_p_value.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('ADF_p_value')))

        # Update component contributions
        self.z_contribution.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Z_Contribution')))

        self.volume_contribution.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Volume_Contribution')))

        self.skew_contribution.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Skew_Contribution')))

        self.kurtosis_contribution.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Kurtosis_Contribution')))

        # Update quality metrics
        quality_score = self.quality_to_score(latency_quality)
        self.latency_quality_score.labels(
            symbol=symbol,
            sector=sector,
            latency_quality=latency_quality
        ).set(quality_score)

        # Update position status
        position_numeric = self.position_to_numeric(row.get('Position_Status'))
        self.position_status.labels(symbol=symbol, sector=sector).set(position_numeric)

        # Update market data
        self.close_price.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Close_Price')))

        self.volume.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Volume')))

        # Update throughput metrics
        self.stocks_per_second.labels(run_id=run_id).set(
            self.safe_float(row.get('Throughput_stocks_per_second')))

        self.processing_efficiency.labels(run_id=run_id).set(
            self.safe_float(row.get('Throughput_processing_efficiency')))

        self.signals_per_second.labels(run_id=run_id).set(
            self.safe_float(row.get('Throughput_signals_per_second')))

        # Update latency percentiles
        for component in ['data_fetch', 'signal_generation', 'position_update', 'csv_write', 'end_to_end']:
            for percentile in ['min', 'max', 'avg', 'p50', 'p95', 'p99']:
                csv_column = f'Latency_{component}_{percentile}_ms'
                metric_key = f'{component}_{percentile}'

                if csv_column in row and metric_key in self.latency_percentiles:
                    value = self.safe_float(row.get(csv_column))
                    self.latency_percentiles[metric_key].labels(run_id=run_id).set(value)

        # Update portfolio metrics (use any row as they appear consistent)
        self.portfolio_return.set(self.safe_float(row.get('Portfolio_total_return_pct')))
        self.portfolio_win_rate.set(self.safe_float(row.get('Portfolio_win_rate')))
        self.portfolio_drawdown.set(self.safe_float(row.get('Portfolio_drawdown_pct')))
        self.portfolio_total_trades.set(self.safe_float(row.get('Portfolio_total_trades')))

        # Update risk-adjusted signal
        self.risk_adjusted_signal.labels(symbol=symbol, sector=sector).set(
            self.safe_float(row.get('Risk_Adjusted_Signal')))


class MetricsHandler(BaseHTTPRequestHandler):
    def __init__(self, exporter, *args, **kwargs):
        self.exporter = exporter
        super().__init__(*args, **kwargs)

    def do_GET(self):
        """Handle HTTP GET requests"""
        parsed_path = urlparse(self.path)

        if parsed_path.path == '/metrics':
            # Reload data if requested or if data is stale (older than 5 minutes)
            query_params = parse_qs(parsed_path.query)
            force_reload = 'reload' in query_params

            if force_reload or (time.time() - self.exporter.last_update > 300):
                try:
                    self.exporter.load_and_export_data()
                except Exception as e:
                    logger.error(f"Error reloading data: {e}")

            # Generate and return metrics
            try:
                output = generate_latest(self.exporter.registry)
                self.send_response(200)
                self.send_header('Content-Type', CONTENT_TYPE_LATEST)
                self.end_headers()
                self.wfile.write(output)
            except Exception as e:
                logger.error(f"Error generating metrics: {e}")
                self.send_error(500)

        elif parsed_path.path == '/health':
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain')
            self.end_headers()
            health_status = "OK" if os.path.exists(self.exporter.csv_file_path) else "CSV_NOT_FOUND"
            self.wfile.write(health_status.encode())

        elif parsed_path.path == '/':
            self.send_response(200)
            self.send_header('Content-Type', 'text/html')
            self.end_headers()
            html = f"""
            <html>
            <head><title>Trading Signal CSV to Prometheus Exporter</title></head>
            <body>
            <h1>📊 Trading Signal CSV to Prometheus Exporter</h1>
            <h2>Status</h2>
            <p><strong>CSV File:</strong> {self.exporter.csv_file_path}</p>
            <p><strong>Last Update:</strong> {datetime.fromtimestamp(self.exporter.last_update).isoformat() if self.exporter.last_update > 0 else 'Never'}</p>
            <p><strong>File Exists:</strong> {'✅ Yes' if os.path.exists(self.exporter.csv_file_path) else '❌ No'}</p>

            <h2>Endpoints</h2>
            <ul>
                <li><a href="/metrics">📈 Metrics</a> - Prometheus metrics endpoint</li>
                <li><a href="/metrics?reload=true">🔄 Reload Metrics</a> - Force reload from CSV</li>
                <li><a href="/health">❤️ Health Check</a> - System health status</li>
            </ul>

            <h2>Key Metrics Available</h2>
            <ul>
                <li><strong>Latency:</strong> data_fetch, signal_generation, end_to_end</li>
                <li><strong>Signals:</strong> signal_strength, risk_adjusted_signal</li>
                <li><strong>Portfolio:</strong> returns, win_rate, drawdown, total_trades</li>
                <li><strong>Throughput:</strong> stocks_per_second, processing_efficiency</li>
                <li><strong>Technical:</strong> z_score, volume_spike, skewness, kurtosis</li>
            </ul>

            <h2>Usage Examples</h2>
            <pre>
# View raw metrics
curl http://localhost:8080/metrics

# Force data reload
curl http://localhost:8080/metrics?reload=true

# Check health
curl http://localhost:8080/health
            </pre>
            </body>
            </html>
            """
            self.wfile.write(html.encode())
        else:
            self.send_error(404)

    def log_message(self, format, *args):
        """Override to use our logger"""
        logger.info(f"{self.address_string()} - {format % args}")


def create_handler(exporter):
    """Create a request handler with the exporter instance"""

    def handler(*args, **kwargs):
        return MetricsHandler(exporter, *args, **kwargs)

    return handler


def main():
    parser = argparse.ArgumentParser(
        description='CSV to Prometheus Exporter for Trading Signal Data',
        epilog="""
Examples:
  %(prog)s --csv-file signal_strength_COMPREHENSIVE_METRICS.csv
  %(prog)s --csv-file data.csv --port 9999 --reload-interval 60
  %(prog)s --csv-file /path/to/data.csv --host 127.0.0.1
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter
    )

    parser.add_argument('--csv-file', required=True,
                        help='Path to the CSV file containing trading signal data')
    parser.add_argument('--port', type=int, default=8080,
                        help='Port to serve metrics on (default: 8080)')
    parser.add_argument('--host', default='0.0.0.0',
                        help='Host to bind to (default: 0.0.0.0)')
    parser.add_argument('--reload-interval', type=int, default=300,
                        help='Auto-reload interval in seconds, 0 to disable (default: 300)')

    args = parser.parse_args()

    # Validate CSV file exists
    if not os.path.exists(args.csv_file):
        logger.error(f"CSV file not found: {args.csv_file}")
        return 1

    # Create exporter
    exporter = CSVPrometheusExporter(args.csv_file)

    # Load initial data
    try:
        exporter.load_and_export_data()
    except Exception as e:
        logger.error(f"Failed to load initial data: {e}")
        return 1

    # Setup auto-reload if requested
    if args.reload_interval > 0:
        def auto_reload():
            while True:
                time.sleep(args.reload_interval)
                try:
                    exporter.load_and_export_data()
                except Exception as e:
                    logger.error(f"Auto-reload failed: {e}")

        reload_thread = threading.Thread(target=auto_reload, daemon=True)
        reload_thread.start()
        logger.info(f"Auto-reload enabled every {args.reload_interval} seconds")

    # Start HTTP server
    handler_class = create_handler(exporter)
    server = HTTPServer((args.host, args.port), handler_class)

    logger.info(f"🚀 CSV to Prometheus Exporter started successfully!")
    logger.info(f"📊 Server running on http://{args.host}:{args.port}")
    logger.info(f"📈 Metrics endpoint: http://{args.host}:{args.port}/metrics")
    logger.info(f"📁 CSV file: {args.csv_file}")
    logger.info(f"Press Ctrl+C to stop")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("🛑 Shutting down server...")
        server.shutdown()
        return 0


if __name__ == '__main__':
    exit(main())