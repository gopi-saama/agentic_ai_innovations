# Site360AI Planning Platform

A comprehensive platform for clinical trial site selection optimization, featuring an interactive web application that connects to a FastAPI backend for data processing and optimization.

## Project Structure

- **backend/**: FastAPI backend server for site optimization
- **frontend/**: Next.js web application for visualization and interaction
- **site-selection/**: Legacy code and data models

## Getting Started

### Prerequisites

- Python 3.8+ for backend
- Node.js 16+ for frontend
- npm or yarn package manager

### Backend Setup

1. Navigate to the backend directory:
   ```bash
   cd backend
   ```

2. Create a virtual environment:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. Install dependencies:
   ```bash
   # Option 1: Use uv package manager (recommended)
   ../install_dependencies.sh
   
   # Option 2: Install using pip
   pip install -e ..
   ```

4. Set up environment variables:
   ```bash
   cp .env.example .env
   # Edit .env with appropriate values
   ```

5. Start the backend server:
   ```bash
   uvicorn app:app --reload --port 8000
   ```

   The API will be available at http://localhost:8000/api/

### Frontend Setup

1. Navigate to the frontend directory:
   ```bash
   cd frontend
   ```

2. Install dependencies:
   ```bash
   npm install
   # or
   yarn
   ```

3. Set up environment variables:
   ```bash
   cp .env.local.example .env.local
   # Edit .env.local with appropriate values
   ```

4. Start the development server:
   ```bash
   npm run dev
   # or
   yarn dev
   ```

   The web application will be available at http://localhost:3000/

### Run Both Services Together

From the frontend directory, you can run both services with one command:

```bash
npm run dev:all
# or
yarn dev:all
```

## API Documentation

When the backend is running, API documentation is available at:

- Swagger UI: http://localhost:8000/api/docs
- ReDoc: http://localhost:8000/api/redoc

## Key Features

- **Site Selection Optimization**: Generate optimized site portfolios based on multiple objectives
- **Interactive Visualization**: Explore optimization results through maps and charts
- **Strategy Comparison**: Compare different optimization strategies side-by-side
- **Constraint Configuration**: Fine-tune optimization constraints through an intuitive UI

## Development

This project uses:

- FastAPI for the backend API
- SQLAlchemy for database ORM
- PostgreSQL for database storage
- Next.js and React for the frontend
- Chart.js for data visualization
- Leaflet for map visualization
- Bootstrap for UI components

## License

This project is proprietary and confidential.
