# Real-Time Stock Market Analysis Dashboard

A comprehensive real-time stock market analysis platform that streams live stock data, computes technical indicators, and provides interactive visualizations through a web dashboard and Python plotting interface.

## Demo Video

<video controls width="100%">
  <source src="app_demo/stock_market_real_time.mp4" type="video/mp4">
  Your browser does not support the video tag.
</video>

## Table of Contents
- [Features](#features)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Usage](#usage)
- [API Endpoints](#api-endpoints)
- [Configuration](#configuration)
- [Contributing](#contributing)

## Features

- **Real-Time Data Streaming**: Continuously streams stock price data from CSV files through Apache Kafka
- **Technical Analysis**: Computes key indicators including:
  - Simple Moving Averages (SMA20, SMA50)
  - Relative Strength Index (RSI)
  - Volume Weighted Average Price (VWAP)
- **Interactive Web Dashboard**: Modern trading dashboard with candlestick charts using Lightweight Charts
- **WebSocket Integration**: Real-time updates pushed to connected clients
- **Python Visualization**: Matplotlib-based consumer for real-time plotting with moving averages
- **Historical Data Support**: Loads and displays historical stock data on startup
- **Microservices Architecture**: Modular design with separate producer, backend, and consumer components

## Architecture

The application follows a microservices architecture with the following components:

### Producer Service
- Reads stock data from CSV files (currently AAPL.csv)
- Publishes data to Kafka topic at regular intervals
- Containerized with Docker for easy deployment

### Backend Service
- FastAPI-based REST and WebSocket server
- Consumes data from Kafka topics
- Computes technical indicators using pandas
- Broadcasts enriched data to WebSocket clients
- Provides historical data endpoint

### Frontend
- Single-page HTML application
- Lightweight Charts library for professional candlestick visualization
- Real-time WebSocket updates
- Displays live technical indicators

### Consumer Service
- Python script for data consumption and visualization
- Real-time matplotlib animation with price and moving average plots
- Dark theme optimized for trading interfaces

### Data Flow
```
CSV Data → Producer → Kafka → Backend → WebSocket → Frontend
                    → Consumer → Matplotlib Plot
```

## Prerequisites

- Python 3.8+
- Apache Kafka (running on localhost:9092)
- Node.js (for frontend dependencies, though currently using CDN)
- Docker (optional, for containerized deployment)

### Python Dependencies
- fastapi
- uvicorn
- aiokafka
- pandas
- kafka-python
- matplotlib
- websockets

## Installation

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd stock-market-analysis
   ```

2. **Install Python dependencies**
   ```bash
   pip install fastapi uvicorn aiokafka pandas kafka-python matplotlib
   ```

3. **Prepare data**
   Place your stock CSV files in the `data/stocks/` directory. The CSV should contain columns: Date, Open, High, Low, Close, Volume.

## Usage

### Starting the Services

1.  **Start Apache Kafka** :
   docker compose up -d

2. **Start the Producer** (in a separate terminal):
   ```bash
   cd app
   cd backend
   python producer.py
   ```
   This will begin streaming AAPL stock data to the Kafka topic.

3. **Start the Backend Server** (in another terminal):
   ```bash
   cd app
   cd backend
   python main.py
   ```
   The server will start on `http://localhost:8000`.

4. **Open the Frontend**:
   Open `frontend/index.html` in your web browser. The dashboard will automatically connect to the WebSocket and display real-time data.


### Viewing the Dashboard

- The web dashboard displays candlestick charts with real-time price updates
- Technical indicators (SMA20, RSI, VWAP) are shown below the chart
- Historical data is loaded on page load for context
- The chart automatically scrolls to show the latest data

## API Endpoints

### REST Endpoints
- `GET /history` - Returns historical stock data for chart initialization

### WebSocket Endpoints
- `ws://localhost:8000/ws` - Real-time data stream with computed analytics

### WebSocket Message Format
```json
{
  "timestamp": "2023-01-01",
  "Open": 150.00,
  "High": 155.00,
  "Low": 149.00,
  "Close": 152.50,
  "Volume": 1000000,
  "sma20": 148.75,
  "sma50": 145.20,
  "rsi": 65.30,
  "vwap": 151.80
}
```

## Configuration

### Kafka Configuration
- Bootstrap servers: `localhost:9092`
- Topic: `AAPL` (producer) / `AppleStockData` (backend) - Note: Ensure topic names match in your setup

### Backend Configuration
- WebSocket clients list maintained in memory
- Data store limited to last 500 ticks for performance
- CORS enabled for frontend communication

### Frontend Configuration
- Chart dimensions: Responsive to window size
- Theme: Dark mode optimized for trading
- Real-time scroll enabled by default

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request


## Future Enhancements

- Support for multiple stock symbols
- Additional technical indicators (MACD, Bollinger Bands, etc.)
- User authentication and portfolio management
- Alert system for price thresholds
- Database integration for persistent storage
- Docker Compose for full stack deployment
- REST API for external integrations</content>