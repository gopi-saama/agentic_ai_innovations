import React from 'react';
import { Card, Row, Col } from 'react-bootstrap';
import { Portfolio } from '@/types';
import MetricsChart from './charts/MetricsChart';
import ScoresChart from './charts/ScoresChart';

interface ChartsPanelProps {
  portfolios: Portfolio[];
  selectedStrategyName?: string;
}

const ChartsPanel: React.FC<ChartsPanelProps> = ({ portfolios, selectedStrategyName }) => {
  return (
    <Card className="shadow-sm mb-4">
      <Card.Header className="bg-light">
        <h5 className="card-title mb-0">Strategy Performance</h5>
      </Card.Header>
      <Card.Body>
        <Row>
          <Col md={6}>
            <MetricsChart portfolios={portfolios} selectedStrategyName={selectedStrategyName} />
            <h6 className="text-center mt-2 text-muted">Key Metrics Comparison</h6>
          </Col>
          <Col md={6}>
            <ScoresChart portfolios={portfolios} selectedStrategyName={selectedStrategyName} />
            <h6 className="text-center mt-2 text-muted">Performance Score Analysis</h6>
          </Col>
        </Row>
      </Card.Body>
    </Card>
  );
};

export default ChartsPanel;
