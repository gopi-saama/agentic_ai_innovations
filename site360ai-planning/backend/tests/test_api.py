"""
Tests for the FastAPI endpoints.
"""
import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, MagicMock

from backend.app import app
from backend.site_optimisation.models.site import Site
from backend.site_optimisation.models.optimization import PortfolioCandidate


@pytest.fixture
def client():
    """Create a test client for the FastAPI app."""
    return TestClient(app)


@pytest.fixture
def mock_sites():
    """Create mock site data."""
    return [
        Site(
            id="SITE001",
            name="Test Site 1",
            country="United States",
            region="Northeast",
            enrollment_capacity=100,
            coordinates={"latitude": 40.7128, "longitude": -74.0060}
        ),
        Site(
            id="SITE002",
            name="Test Site 2",
            country="Germany",
            region="Bavaria",
            enrollment_capacity=75,
            coordinates={"latitude": 48.1351, "longitude": 11.5820}
        ),
        Site(
            id="SITE003",
            name="Test Site 3",
            country="Japan",
            region="Kanto",
            enrollment_capacity=50,
            coordinates={"latitude": 35.6762, "longitude": 139.6503}
        ),
    ]


@pytest.fixture
def mock_strategies():
    """Create mock strategy data."""
    return [
        {
            "name": "Balanced",
            "weights": {
                "timeline": 0.25,
                "cost": 0.25,
                "quality": 0.25,
                "diversity": 0.25
            },
            "color": "#3366CC"
        },
        {
            "name": "Cost Focused",
            "weights": {
                "timeline": 0.1,
                "cost": 0.7,
                "quality": 0.1,
                "diversity": 0.1
            },
            "color": "#DC3912"
        },
        {
            "name": "Quality Focused",
            "weights": {
                "timeline": 0.1,
                "cost": 0.1,
                "quality": 0.7,
                "diversity": 0.1
            },
            "color": "#FF9900"
        }
    ]


class TestHealthEndpoints:
    """Test health and info endpoints."""

    def test_root(self, client):
        """Test the root endpoint."""
        response = client.get("/")
        assert response.status_code == 200
        data = response.json()
        assert "name" in data
        assert "version" in data
        assert "endpoints" in data

    def test_health_check(self, client):
        """Test the health check endpoint."""
        response = client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "ok"
        assert "timestamp" in data
        assert "version" in data
        assert "uptime" in data
        assert "services" in data

    def test_metrics(self, client):
        """Test the metrics endpoint."""
        response = client.get("/api/metrics")
        assert response.status_code == 200
        data = response.json()
        assert "uptime_seconds" in data
        assert "total_requests" in data
        assert "status" in data
        assert "timestamp" in data


class TestSitesEndpoints:
    """Test sites endpoints."""

    @patch("backend.site_optimisation.get_sites")
    def test_get_sites(self, mock_get_sites, client, mock_sites):
        """Test the get_sites endpoint."""
        mock_get_sites.return_value = mock_sites
        response = client.get("/api/sites")
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert len(data["sites"]) == 3
        assert "pagination" in data

    @patch("backend.site_optimisation.get_sites")
    def test_get_sites_with_pagination(self, mock_get_sites, client, mock_sites):
        """Test the get_sites endpoint with pagination."""
        mock_get_sites.return_value = mock_sites
        response = client.get("/api/sites?skip=1&limit=1")
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert len(data["sites"]) == 1
        assert data["pagination"]["skip"] == 1
        assert data["pagination"]["limit"] == 1
        assert data["pagination"]["total"] == 3
        assert data["sites"][0]["id"] == "SITE002"

    @patch("backend.site_optimisation.get_site_by_id")
    def test_get_site_by_id(self, mock_get_site_by_id, client, mock_sites):
        """Test the get_site_by_id endpoint."""
        mock_get_site_by_id.return_value = mock_sites[0]
        response = client.get("/api/sites/SITE001")
        assert response.status_code == 200
        data = response.json()
        assert data["id"] == "SITE001"
        assert data["name"] == "Test Site 1"
        assert data["country"] == "United States"

    @patch("backend.site_optimisation.get_site_by_id")
    def test_get_site_by_id_not_found(self, mock_get_site_by_id, client):
        """Test the get_site_by_id endpoint with non-existent ID."""
        mock_get_site_by_id.side_effect = ValueError("Site with ID UNKNOWN not found")
        response = client.get("/api/sites/UNKNOWN")
        assert response.status_code == 404
        data = response.json()
        assert data["success"] is False
        assert "error" in data


class TestStrategiesEndpoints:
    """Test strategies endpoints."""

    @patch("backend.site_optimisation.get_strategies")
    def test_get_strategies(self, mock_get_strategies, client, mock_strategies):
        """Test the get_strategies endpoint."""
        mock_get_strategies.return_value = mock_strategies
        response = client.get("/api/strategies")
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert len(data["strategies"]) == 3
        assert data["strategies"][0]["name"] == "Balanced"

    @patch("backend.site_optimisation.get_strategy")
    def test_get_strategy(self, mock_get_strategy, client, mock_strategies):
        """Test the get_strategy endpoint."""
        mock_get_strategy.return_value = mock_strategies[0]
        response = client.get("/api/strategies/Balanced")
        assert response.status_code == 200
        data = response.json()
        assert data["name"] == "Balanced"
        assert data["color"] == "#3366CC"

    @patch("backend.site_optimisation.get_strategy")
    def test_get_strategy_not_found(self, mock_get_strategy, client):
        """Test the get_strategy endpoint with non-existent name."""
        mock_get_strategy.side_effect = ValueError("Strategy with name UNKNOWN not found")
        response = client.get("/api/strategies/UNKNOWN")
        assert response.status_code == 404
        data = response.json()
        assert data["success"] is False
        assert "error" in data


class TestOptimizationEndpoints:
    """Test optimization endpoints."""

    @patch("backend.site_optimisation.optimize_portfolios")
    def test_optimize(self, mock_optimize, client):
        """Test the optimize endpoint."""
        # Mock the optimize_portfolios function
        mock_result = [
            {
                'id': 'portfolio1',
                'name': 'Balanced',
                'color': '#3366CC',
                'metrics': {
                    'projected_lpi': 24.5,
                    'cost_per_patient': 45000,
                    'diversity_index': 0.35,
                    'risk_profile': 15.5,
                    'enrollment_capacity': 600
                },
                'scores': {
                    'timeline': 0.8,
                    'cost': 0.75,
                    'quality': 0.85,
                    'diversity': 0.7,
                    'composite': 0.78
                },
                'sites': [
                    {
                        'id': 'SITE001',
                        'name': 'Test Site 1',
                        'country': 'United States',
                        'region': 'Northeast',
                        'enrollment_capacity': 100,
                        'coordinates': {'latitude': 40.7128, 'longitude': -74.0060}
                    }
                ]
            }
        ]
        mock_optimize.return_value = mock_result

        # Send request
        request_body = {
            "max_cost_per_patient": 55000,
            "max_timeline_months": 28,
            "min_diversity_score": 0.15,
            "target_enrollment": 590
        }
        response = client.post("/api/optimize", json=request_body)

        # Verify response
        assert response.status_code == 201  # Created
        data = response.json()
        assert data["success"] is True
        assert len(data["portfolios"]) == 1
        assert data["portfolios"][0]["name"] == "Balanced"


class TestVersioning:
    """Test API versioning."""

    @patch("backend.site_optimisation.get_sites")
    def test_v1_sites(self, mock_get_sites, client, mock_sites):
        """Test the v1 sites endpoint."""
        mock_get_sites.return_value = mock_sites
        response = client.get("/api/v1/sites")
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert len(data["sites"]) == 3
