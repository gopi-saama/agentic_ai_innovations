import React, { useState, useEffect } from 'react';
import Head from 'next/head';
import Link from 'next/link';
import { Container, Row, Col, Navbar, Alert, Button, ButtonGroup } from 'react-bootstrap';
import ConstraintsPanel from '@/components/ConstraintsPanel';
import StrategySelection from '@/components/StrategySelection';
import ChartsPanel from '@/components/ChartsPanel';
import SitesMap from '@/components/SitesMap';
import SitesTable from '@/components/SitesTable';
import { fetchSites, fetchStrategies, runOptimization } from '@/api/client';
import { OptimizationConstraints, Site, Strategy, Portfolio, OptimizationResult } from '@/types';

export default function Home() {
  // State variables
  const [allSites, setAllSites] = useState<Site[]>([]);
  const [strategies, setStrategies] = useState<Strategy[]>([]);
  const [portfolios, setPortfolios] = useState<Portfolio[]>([]);
  const [selectedPortfolio, setSelectedPortfolio] = useState<Portfolio | null>(null);
  const [isLoadingStrategies, setIsLoadingStrategies] = useState(true);
  const [isLoadingSites, setIsLoadingSites] = useState(true);
  const [isOptimizing, setIsOptimizing] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Load initial data
  useEffect(() => {
    const loadInitialData = async () => {
      try {
        // Load strategies
        setIsLoadingStrategies(true);
        const strategiesData = await fetchStrategies();
        setStrategies(strategiesData);
        setIsLoadingStrategies(false);

        // Load sites
        setIsLoadingSites(true);
        const sitesData = await fetchSites();
        setAllSites(sitesData);
        setIsLoadingSites(false);

        // Try to load saved optimization results from localStorage
        const savedPortfolios = localStorage.getItem('optimizationPortfolios');
        const savedSelectedPortfolio = localStorage.getItem('selectedPortfolio');
        
        if (savedPortfolios) {
          const parsedPortfolios = JSON.parse(savedPortfolios);
          setPortfolios(parsedPortfolios);
          
          if (savedSelectedPortfolio) {
            const parsedSelectedPortfolio = JSON.parse(savedSelectedPortfolio);
            setSelectedPortfolio(parsedSelectedPortfolio);
          } else if (parsedPortfolios.length > 0) {
            setSelectedPortfolio(parsedPortfolios[0]);
          }
        }
      } catch (err) {
        setError('Failed to load initial data. Please refresh the page and try again.');
        setIsLoadingStrategies(false);
        setIsLoadingSites(false);
        console.error('Error loading initial data:', err);
      }
    };

    loadInitialData();
  }, []);

  // Handle running optimization
  const handleRunOptimization = async (constraints: OptimizationConstraints) => {
    try {
      setError(null);
      setIsOptimizing(true);
      
      const result = await runOptimization(constraints);
      
      if (result.portfolios && result.portfolios.length > 0) {
        setPortfolios(result.portfolios);
        // Select the first portfolio by default
        setSelectedPortfolio(result.portfolios[0]);
        
        // Save optimization results to localStorage
        localStorage.setItem('optimizationPortfolios', JSON.stringify(result.portfolios));
        localStorage.setItem('selectedPortfolio', JSON.stringify(result.portfolios[0]));
      } else {
        setError('No portfolios found that meet the constraints. Try relaxing your constraints.');
        setPortfolios([]);
        setSelectedPortfolio(null);
        
        // Clear localStorage when no results
        localStorage.removeItem('optimizationPortfolios');
        localStorage.removeItem('selectedPortfolio');
      }
      
      setIsOptimizing(false);
    } catch (err) {
      setError('Optimization failed. Please check the constraints and try again.');
      setIsOptimizing(false);
      console.error('Error running optimization:', err);
    }
  };

  // Handle selecting a strategy
  const handleSelectStrategy = (strategyName: string) => {
    const portfolio = portfolios.find(p => p.name === strategyName);
    if (portfolio) {
      setSelectedPortfolio(portfolio);
      // Save selected portfolio to localStorage
      localStorage.setItem('selectedPortfolio', JSON.stringify(portfolio));
    }
  };

  // Clear optimization results
  const clearOptimizationResults = () => {
    // Clear state
    setPortfolios([]);
    setSelectedPortfolio(null);
    
    // Clear localStorage
    localStorage.removeItem('optimizationPortfolios');
    localStorage.removeItem('selectedPortfolio');
  };

  // Refresh optimization results (undo changes)
  const refreshOptimizationResults = () => {
    // Load from localStorage
    const savedPortfolios = localStorage.getItem('optimizationPortfolios');
    const savedSelectedPortfolio = localStorage.getItem('selectedPortfolio');
    
    if (savedPortfolios) {
      const parsedPortfolios = JSON.parse(savedPortfolios);
      setPortfolios(parsedPortfolios);
      
      if (savedSelectedPortfolio) {
        const parsedSelectedPortfolio = JSON.parse(savedSelectedPortfolio);
        setSelectedPortfolio(parsedSelectedPortfolio);
      } else if (parsedPortfolios.length > 0) {
        setSelectedPortfolio(parsedPortfolios[0]);
      }
    }
  };

  return (
    <>
      <Head>
        <title>Site360AI Planning</title>
        <meta name="description" content="Clinical trial site selection and optimization" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <link rel="icon" href="/favicon.ico" />
      </Head>

      <Navbar bg="primary" variant="dark">
        <Container>
          <Navbar.Brand href="#">
            <span className="fw-bold">Site360AI</span> Planning
          </Navbar.Brand>
          <Navbar.Toggle />
          <Navbar.Collapse className="justify-content-end">
            <Link href="/history" className="btn btn-outline-light">
                <i className="bi bi-clock-history me-1"></i> Optimization History
            </Link>
          </Navbar.Collapse>
        </Container>
      </Navbar>

      <Container fluid className="mt-4">
        {error && (
          <Alert variant="danger" onClose={() => setError(null)} dismissible>
            {error}
          </Alert>
        )}

        <Row>
          {/* Sidebar - Constraints and Strategies */}
          <Col lg={3}>
            <ConstraintsPanel
              onRunOptimization={handleRunOptimization}
              isOptimizing={isOptimizing}
            />
            
            <StrategySelection 
              strategies={strategies}
              isLoading={isLoadingStrategies || isOptimizing}
              selectedPortfolio={selectedPortfolio}
              onSelectStrategy={handleSelectStrategy}
            />
          </Col>

          {/* Main Content Area */}
          <Col lg={9}>
            {/* Action buttons and charts */}
            {portfolios.length > 0 && (
              <>
                <div className="mb-3 d-flex justify-content-end">
                  <ButtonGroup>
                    <Button 
                      variant="outline-secondary" 
                      onClick={refreshOptimizationResults}
                      title="Reset to saved results"
                    >
                      <i className="bi bi-arrow-clockwise"></i> Reset
                    </Button>
                    <Button 
                      variant="outline-danger" 
                      onClick={clearOptimizationResults}
                      title="Clear optimization results"
                    >
                      <i className="bi bi-trash"></i> Clear Results
                    </Button>
                  </ButtonGroup>
                </div>
                <ChartsPanel
                  portfolios={portfolios}
                  selectedStrategyName={selectedPortfolio?.name}
                />
              </>
            )}

            {/* Map */}
            <SitesMap
              allSites={allSites}
              selectedSites={selectedPortfolio?.sites || []}
            />

            {/* Sites Table */}
            <SitesTable sites={selectedPortfolio?.sites || []} />
          </Col>
        </Row>
      </Container>

      <footer className="footer mt-auto py-3 bg-light">
        <Container className="text-center">
          <span className="text-muted">Site360AI Planning © 2025</span>
        </Container>
      </footer>
    </>
  );
}
