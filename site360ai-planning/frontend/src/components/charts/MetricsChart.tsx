import React, { useEffect, useRef } from 'react';
import { 
  Chart as ChartJS, 
  RadialLinearScale, 
  PointElement, 
  LineElement, 
  Filler, 
  Tooltip, 
  Legend,
  ChartData,
  ChartOptions,
  ChartTypeRegistry
} from 'chart.js';
import { Radar } from 'react-chartjs-2';
import { Portfolio } from '@/types';

// Register Chart.js components
ChartJS.register(
  RadialLinearScale, 
  PointElement, 
  LineElement, 
  Filler, 
  Tooltip, 
  Legend
);

interface MetricsChartProps {
  portfolios: Portfolio[];
  selectedStrategyName?: string;
}

const MetricsChart: React.FC<MetricsChartProps> = ({ portfolios, selectedStrategyName }) => {
  const chartRef = useRef<ChartJS<'radar', number[], unknown>>(null);

  // Define the metrics we want to display
  const metricLabels = [
    'Timeline (months)', 
    'Cost ($ thousands)', 
    'Quality Risk (%)',
    'Diversity Index'
  ];

  // Create chart data
  const chartData: ChartData<'radar'> = {
    labels: metricLabels,
    datasets: portfolios.map((p) => ({
      label: p.name,
      data: [
        p.metrics.projected_lpi,
        p.metrics.cost_per_patient / 1000,
        p.metrics.risk_profile,
        p.metrics.diversity_index
      ],
      backgroundColor: `${p.color}33`, // Add transparency
      borderColor: p.color,
      borderWidth: p.name === selectedStrategyName ? 3 : 2,
      pointBackgroundColor: p.color,
      pointBorderColor: p.color,
      pointRadius: p.name === selectedStrategyName ? 5 : 4,
      pointHoverRadius: 6
    }))
  };

  // Chart options
  const chartOptions: ChartOptions<'radar'> = {
    responsive: true,
    maintainAspectRatio: false,
    plugins: {
      title: {
        display: true,
        text: 'Key Metrics by Strategy',
        font: {
          size: 16,
          weight: 'bold'
        },
        padding: {
          top: 10,
          bottom: 20
        }
      },
      legend: {
        position: 'bottom',
        labels: {
          boxWidth: 12,
          padding: 15
        }
      },
      tooltip: {
        backgroundColor: 'rgba(0, 0, 0, 0.8)',
        titleFont: {
          weight: 'bold'
        },
        padding: 10,
        callbacks: {
          label: function(context) {
            const label = context.dataset.label || '';
            const value = context.raw as number;
            const dataIndex = context.dataIndex;
            
            // Format based on the metric
            if (dataIndex === 0) {
              return `${label}: ${value.toFixed(1)} months`;
            } else if (dataIndex === 1) {
              return `${label}: $${(value * 1000).toFixed(0)}`;
            } else if (dataIndex === 2) {
              return `${label}: ${value.toFixed(1)}%`;
            } else {
              return `${label}: ${value.toFixed(2)}`;
            }
          }
        }
      }
    },
    scales: {
      r: {
        min: 0,
        angleLines: {
          color: 'rgba(0, 0, 0, 0.1)',
          lineWidth: 1
        },
        pointLabels: {
          font: {
            size: 12,
            weight: 'bold'
          },
          color: '#333'
        },
        ticks: {
          display: false,
          backdropColor: 'transparent'
        },
        grid: {
          color: 'rgba(0, 0, 0, 0.1)'
        }
      }
    }
  };

  // Update chart when selected strategy changes
  useEffect(() => {
    if (chartRef.current) {
      chartRef.current.update();
    }
  }, [selectedStrategyName]);

  return (
    <div className="chart-container">
      <Radar ref={chartRef} data={chartData} options={chartOptions} />
    </div>
  );
};

export default MetricsChart;
