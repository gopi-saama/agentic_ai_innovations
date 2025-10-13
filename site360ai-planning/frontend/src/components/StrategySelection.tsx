import React from 'react';
import { Card, ListGroup, Spinner } from 'react-bootstrap';
import { Portfolio, Strategy } from '@/types';
import { formatCurrency, formatNumber, formatDecimal } from '@/utils/formatters';

interface StrategySelectionProps {
  strategies: Strategy[];
  isLoading: boolean;
  selectedPortfolio: Portfolio | null;
  onSelectStrategy: (strategyName: string) => void;
}

const StrategySelection: React.FC<StrategySelectionProps> = ({
  strategies,
  isLoading,
  selectedPortfolio,
  onSelectStrategy,
}) => {
  return (
    <Card className="shadow-sm mb-4">
      <Card.Header className="bg-light">
        <h5 className="card-title mb-0">Strategy Selection</h5>
      </Card.Header>
      <Card.Body>
        {isLoading ? (
          <div className="text-center py-3">
            <Spinner animation="border" role="status" variant="primary">
              <span className="visually-hidden">Loading...</span>
            </Spinner>
            <p className="mt-2 text-muted">Loading strategies...</p>
          </div>
        ) : (
          <ListGroup id="strategy-list" className="mb-3">
            {strategies.map((strategy) => (
              <ListGroup.Item
                key={strategy.name}
                action
                className="strategy-item d-flex align-items-center"
                active={selectedPortfolio?.name === strategy.name}
                onClick={() => onSelectStrategy(strategy.name)}
              >
                <span 
                  className="strategy-color-indicator" 
                  style={{ backgroundColor: strategy.color }}
                />
                <span>{strategy.name}</span>
              </ListGroup.Item>
            ))}
          </ListGroup>
        )}
        
        {selectedPortfolio && (
          <div id="strategy-details" className="mt-3">
            <hr />
            <h6 className="fw-bold">Strategy Details</h6>
            <ListGroup variant="flush">
              <ListGroup.Item className="d-flex justify-content-between align-items-center">
                <span>Total Sites:</span>
                <span id="detail-total-sites" className="badge bg-primary rounded-pill">
                  {selectedPortfolio.sites.length}
                </span>
              </ListGroup.Item>
              <ListGroup.Item className="d-flex justify-content-between align-items-center">
                <span>Projected LPI:</span>
                <span id="detail-projected-lpi" className="text-end">
                  {formatDecimal(selectedPortfolio.metrics.projected_lpi)} months
                </span>
              </ListGroup.Item>
              <ListGroup.Item className="d-flex justify-content-between align-items-center">
                <span>Cost per Patient:</span>
                <span id="detail-cost-per-patient" className="text-end">
                  {formatCurrency(selectedPortfolio.metrics.cost_per_patient)}
                </span>
              </ListGroup.Item>
              <ListGroup.Item className="d-flex justify-content-between align-items-center">
                <span>Diversity Index:</span>
                <span id="detail-diversity-index" className="text-end">
                  {formatDecimal(selectedPortfolio.metrics.diversity_index)}
                </span>
              </ListGroup.Item>
              <ListGroup.Item className="d-flex justify-content-between align-items-center">
                <span>Risk Profile:</span>
                <span id="detail-risk-profile" className="text-end">
                  {formatDecimal(selectedPortfolio.metrics.risk_profile)}%
                </span>
              </ListGroup.Item>
              <ListGroup.Item className="d-flex justify-content-between align-items-center">
                <span>Enrollment Capacity:</span>
                <span id="detail-enrollment-capacity" className="text-end">
                  {formatNumber(selectedPortfolio.metrics.enrollment_capacity)}
                </span>
              </ListGroup.Item>
            </ListGroup>
          </div>
        )}
      </Card.Body>
    </Card>
  );
};

export default StrategySelection;
