import axios from 'axios';
import { OptimizationConstraints, Site, Strategy, OptimizationResult, OptimizationRun } from '@/types';

const apiClient = axios.create({
  baseURL: '/api',
  headers: {
    'Content-Type': 'application/json',
  },
});

export const fetchSites = async (): Promise<Site[]> => {
  const response = await apiClient.get('/sites');
  if (response.data.success) {
    return response.data.sites;
  }
  throw new Error(response.data.error || 'Failed to fetch sites');
};

export const fetchStrategies = async (): Promise<Strategy[]> => {
  const response = await apiClient.get('/strategies');
  if (response.data.success) {
    return response.data.strategies;
  }
  throw new Error(response.data.error || 'Failed to fetch strategies');
};

export const runOptimization = async (constraints: OptimizationConstraints): Promise<OptimizationResult> => {
  const response = await apiClient.post('/optimize', constraints);
  if (response.data.success) {
    return response.data;
  }
  throw new Error(response.data.error || 'Failed to run optimization');
};

export const fetchOptimizationHistory = async (): Promise<OptimizationRun[]> => {
  const response = await apiClient.get('/optimization/history');
  if (response.data.success) {
    return response.data.runs;
  }
  throw new Error(response.data.error || 'Failed to fetch optimization history');
};

export const fetchOptimizationRunDetails = async (runId: number): Promise<OptimizationRun> => {
  const response = await apiClient.get(`/optimization/history/${runId}`);
  if (response.data.success) {
    return response.data.run;
  }
  throw new Error(response.data.error || 'Failed to fetch optimization run details');
};

export const deleteOptimizationRun = async (runId: number): Promise<boolean> => {
  const response = await apiClient.delete(`/optimization/history/${runId}`);
  if (response.data.success) {
    return true;
  }
  throw new Error(response.data.error || 'Failed to delete optimization run');
};

export default apiClient;
