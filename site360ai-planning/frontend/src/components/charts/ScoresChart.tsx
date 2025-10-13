import React, { useEffect, useRef } from 'react';
import {
  Chart as ChartJS,
  CategoryScale,
  LinearScale,
  BarElement,
  Title,
  Tooltip,
  Legend,
  ChartData,
  ChartOptions,
  ChartTypeRegistry
} from 'chart.js';
import { Bar } from 'react-chartjs-2';
import { Portfolio } from '@/types';

// Register Chart.js components
ChartJS.register(
  CategoryScale,
  LinearScale,
  BarElement,
  Title,
  Tooltip,
  Legend
);

interface ScoresChartProps {
  portfolios: Portfolio[];
  selectedStrategyName?: string;
}

const ScoresChart: React.FC<ScoresChartProps> = ({ portfolios, selectedStrategyName }) => {
  const chartRef = useRef<ChartJS<'bar', number[], unknown>>(null);

  // Prepare data for the chart
  const labels = ['Timeline', 'Cost', 'Quality', 'Diversity', 'Composite'];

  // Create chart data
  const chartData: ChartData<'bar'> = {
    labels,
    datasets: portfolios.map(p => ({
      label: p.name,
      data: [
        p.scores.timeline,
        p.scores.cost,
        p.scores.quality,
        p.scores.diversity,
        p.scores.composite
      ],
      backgroundColor: `${p.color}CC`, // Add some transparency
      borderColor: p.name === selectedStrategyName ? '#000000' : p.color,
      borderWidth: p.name === selectedStrategyName ? 2 : 1,
      borderRadius: 4,
      hoverBorderWidth: 2
    }))
  };

  // Chart options
  const chartOptions: ChartOptions<'bar'> = {
    responsive: true,
    maintainAspectRatio: false,
    scales: {
      y: {
        beginAtZero: true,
        max: 1,
        ticks: {
          callback: function(value) {
            return (Number(value) * 100) + '%';
          },
          font: {
            size: 11
          }
        },
        grid: {
          color: 'rgba(0, 0, 0, 0.05)'
        },
        title: {
          display: true,
          text: 'Score (higher is better)',
          font: {
            weight: 'bold'
          },
          padding: 10
        }
      },
      x: {
        grid: {
          display: false
        },
        title: {
          display: true,
          text: 'Objectives',
          font: {
            weight: 'bold'
          },
          padding: 10
        }
      }
    },
    plugins: {
      title: {
        display: true,
        text: 'Performance Scores by Strategy',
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
            return `${label}: ${(value * 100).toFixed(1)}%`;
          }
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
      <Bar ref={chartRef} data={chartData} options={chartOptions} />
    </div>
  );
};

export default ScoresChart;
