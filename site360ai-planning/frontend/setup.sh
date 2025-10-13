#!/bin/bash

# Setup script for Site360AI Planning frontend

# Exit on error
set -e

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${GREEN}Setting up Site360AI Planning frontend...${NC}"

# Change to the frontend directory
cd "$(dirname "$0")"

# Install dependencies
echo -e "${YELLOW}Installing dependencies...${NC}"
npm install

# Create environment file if it doesn't exist
if [ ! -f .env ]; then
  echo -e "${YELLOW}Creating .env file...${NC}"
  cp .env.local.example .env
  echo -e "${GREEN}Created .env from example. Please review and update as needed.${NC}"
fi

# Build the application
echo -e "${YELLOW}Building the application...${NC}"
npm run build

echo -e "${GREEN}Setup complete! Run 'npm run dev' to start the development server.${NC}"
echo -e "${GREEN}To run both frontend and backend together, use 'npm run dev:all'.${NC}"
