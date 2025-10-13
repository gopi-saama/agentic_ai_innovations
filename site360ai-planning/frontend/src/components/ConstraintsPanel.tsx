import React, { useState } from 'react';
import { Card, Form, Button, Spinner } from 'react-bootstrap';
import { formatCurrency, formatNumber } from '@/utils/formatters';
import { OptimizationConstraints } from '@/types';

interface ConstraintsPanelProps {
  onRunOptimization: (constraints: OptimizationConstraints) => Promise<void>;
  isOptimizing: boolean;
}

const ConstraintsPanel: React.FC<ConstraintsPanelProps> = ({
  onRunOptimization,
  isOptimizing,
}) => {
  const [maxCost, setMaxCost] = useState(55000);
  const [maxTimeline, setMaxTimeline] = useState(28);
  const [minDiversity, setMinDiversity] = useState(0.15);
  const [maxRisk, setMaxRisk] = useState(25);
  const [targetEnrollment, setTargetEnrollment] = useState(590);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    onRunOptimization({
      max_cost_per_patient: maxCost,
      max_timeline_months: maxTimeline,
      min_diversity_score: minDiversity,
      max_quality_risk_percentile: maxRisk,
      target_enrollment: targetEnrollment,
    });
  };

  return (
    <Card className="shadow-sm mb-4">
      <Card.Header className="bg-light">
        <h5 className="card-title mb-0">Optimization Constraints</h5>
      </Card.Header>
      <Card.Body>
        <Form id="constraints-form" onSubmit={handleSubmit}>
          <Form.Group className="mb-3">
            <Form.Label htmlFor="max-cost">Max Cost Per Patient ($)</Form.Label>
            <Form.Range 
              id="max-cost"
              min={30000}
              max={100000}
              step={1000}
              value={maxCost}
              onChange={(e) => setMaxCost(parseInt(e.target.value))}
            />
            <div className="d-flex justify-content-between">
              <small>$30,000</small>
              <small id="max-cost-value">{formatCurrency(maxCost)}</small>
              <small>$100,000</small>
            </div>
          </Form.Group>

          <Form.Group className="mb-3">
            <Form.Label htmlFor="max-timeline">Max Timeline (months)</Form.Label>
            <Form.Range 
              id="max-timeline"
              min={12}
              max={48}
              step={1}
              value={maxTimeline}
              onChange={(e) => setMaxTimeline(parseInt(e.target.value))}
            />
            <div className="d-flex justify-content-between">
              <small>12</small>
              <small id="max-timeline-value">{maxTimeline}</small>
              <small>48</small>
            </div>
          </Form.Group>

          <Form.Group className="mb-3">
            <Form.Label htmlFor="min-diversity">Min Diversity Score</Form.Label>
            <Form.Range 
              id="min-diversity"
              min={0.05}
              max={0.5}
              step={0.01}
              value={minDiversity}
              onChange={(e) => setMinDiversity(parseFloat(e.target.value))}
            />
            <div className="d-flex justify-content-between">
              <small>0.05</small>
              <small id="min-diversity-value">{minDiversity}</small>
              <small>0.5</small>
            </div>
          </Form.Group>

          <Form.Group className="mb-3">
            <Form.Label htmlFor="max-risk">Max Quality Risk Percentile</Form.Label>
            <Form.Range 
              id="max-risk"
              min={5}
              max={50}
              step={1}
              value={maxRisk}
              onChange={(e) => setMaxRisk(parseInt(e.target.value))}
            />
            <div className="d-flex justify-content-between">
              <small>5</small>
              <small id="max-risk-value">{maxRisk}</small>
              <small>50</small>
            </div>
          </Form.Group>

          <Form.Group className="mb-3">
            <Form.Label htmlFor="target-enrollment">Target Enrollment</Form.Label>
            <Form.Range 
              id="target-enrollment"
              min={100}
              max={1000}
              step={10}
              value={targetEnrollment}
              onChange={(e) => setTargetEnrollment(parseInt(e.target.value))}
            />
            <div className="d-flex justify-content-between">
              <small>100</small>
              <small id="target-enrollment-value">{formatNumber(targetEnrollment)}</small>
              <small>1,000</small>
            </div>
          </Form.Group>

          <div className="mb-4">
            <Button 
              type="submit" 
              variant="primary" 
              className="w-100" 
              disabled={isOptimizing}
            >
              {isOptimizing && (
                <Spinner 
                  as="span" 
                  animation="border" 
                  size="sm" 
                  role="status" 
                  aria-hidden="true" 
                  className="me-2"
                />
              )}
              Run Optimization
            </Button>
          </div>
        </Form>
      </Card.Body>
    </Card>
  );
};

export default ConstraintsPanel;
