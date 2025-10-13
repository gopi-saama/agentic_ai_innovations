# Changelog

## Unreleased

### Code Quality

- **Optimization Simplification**: Removed `use_weighted_sum` parameter and dual-mode complexity from optimization system
  - `PortfolioOptimizer` now always uses multi-objective mode (NSGA-II with Pareto front)
  - Removed unnecessary branching logic in `PortfolioOptimizationProblem._evaluate()`
  - Simplified solution selection to consistently use weighted sum from Pareto front
  - Updated `WeightOptimizer` to align with multi-objective approach
  - Updated documentation in `WEIGHT_OPTIMIZER_FIX.md` to reflect changes

## 1.0.0 (2025-10-03)

### Features

- **API Versioning**: Added support for versioned APIs with both `/api/v1/...` and `/api/...` endpoints
- **Response Caching**: Implemented in-memory caching for frequently accessed endpoints
- **Pagination**: Enhanced pagination with metadata in responses
- **Health & Metrics**: Added detailed health check and metrics endpoints
- **Configuration Management**: Centralized settings using environment variables
- **Error Handling**: Improved error handling and standardized error responses
- **Middleware**: Added request logging, rate limiting, and CORS middleware
- **Documentation**: Enhanced API documentation with detailed descriptions
- **Testing**: Added comprehensive unit tests for all endpoints

### API Improvements

- Added versioned endpoints for all resources
- Enhanced site retrieval with pagination metadata
- Added cache management endpoints
- Improved documentation for all endpoints
- Standardized response formats

### Technical Changes

- Reorganized code structure for better maintainability
- Implemented dependency injection for cross-cutting concerns
- Added application startup and shutdown event handlers
- Enhanced logging throughout the application
- Created unit tests for all API functionality
- Updated documentation with detailed usage examples
