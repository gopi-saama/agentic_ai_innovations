# Site360AI Planning Frontend

A modern Next.js application for site selection optimization and portfolio planning, built with React, TypeScript, and Bootstrap.

## Features

- Interactive optimization constraints configuration
- Multiple optimization strategies with visual comparison
- Site location visualization with interactive maps
- Performance metrics and score analytics with charts
- Detailed site information and portfolio management

## Tech Stack

- **Framework**: Next.js 14
- **UI Library**: React 18
- **Styling**: Bootstrap 5 with React-Bootstrap
- **Data Visualization**: Chart.js with React-ChartJS-2
- **Mapping**: Leaflet with React-Leaflet
- **API Communication**: Axios
- **Type Safety**: TypeScript
- **Styling Preprocessor**: SASS

## Getting Started

### Prerequisites

- Node.js 16.x or higher
- npm or yarn

### Installation

1. Clone the repository
2. Install dependencies:
   ```bash
   cd frontend
   npm install
   # or
   yarn install
   ```

### Development

Start the development server:

```bash
npm run dev
# or
yarn dev
```

Open [http://localhost:3000](http://localhost:3000) to view the application in your browser.

### Building for Production

Build the application for production:

```bash
npm run build
# or
yarn build
```

Start the production server:

```bash
npm run start
# or
yarn start
```

## API Integration

The frontend communicates with the Site360AI Planning backend API. The API endpoints are proxied through Next.js to avoid CORS issues.

Key API endpoints:

- `/api/sites` - Get all available clinical trial sites
- `/api/strategies` - Get all optimization strategies
- `/api/optimize` - Run portfolio optimization with specified constraints

## Project Structure

```
frontend/
├── public/           # Static files
├── src/
│   ├── api/          # API client and services
│   ├── components/   # React components
│   │   └── charts/   # Chart components
│   ├── pages/        # Next.js pages
│   ├── styles/       # Global styles
│   ├── types/        # TypeScript type definitions
│   └── utils/        # Utility functions
├── next.config.js    # Next.js configuration
├── package.json      # Project dependencies and scripts
└── tsconfig.json     # TypeScript configuration
```

## License

This project is proprietary and confidential.
