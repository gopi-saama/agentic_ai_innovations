import React, { useState, useEffect } from 'react';
import {
  Box,
  Button,
  Card,
  CardContent,
  CardHeader,
  CircularProgress,
  Dialog,
  DialogActions,
  DialogContent,
  DialogContentText,
  DialogTitle,
  Divider,
  Grid,
  IconButton,
  Paper,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  Typography,
  Alert,
  Chip,
  Tooltip
} from '@mui/material';
import {
  DeleteOutline,
  Visibility,
  RestoreOutlined,
  AccessTimeOutlined,
  MoreHoriz
} from '@mui/icons-material';
import { format, parseISO } from 'date-fns';
import { useSnackbar } from 'notistack';
import { useRouter } from 'next/router';

// API utilities
import { fetchOptimizationHistory, fetchOptimizationRunDetails, deleteOptimizationRun } from '../api/client';

/**
 * Component to display and manage optimization history
 */
const OptimizationHistory = () => {
  const [runs, setRuns] = useState([]);
  const [selectedRun, setSelectedRun] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false);
  const [detailsDialogOpen, setDetailsDialogOpen] = useState(false);
  const [deleting, setDeleting] = useState(false);
  
  const { enqueueSnackbar } = useSnackbar();
  const router = useRouter();

  // Fetch optimization history on component mount
  useEffect(() => {
    loadOptimizationHistory();
  }, []);

  // Load optimization history from the API
  const loadOptimizationHistory = async () => {
    setLoading(true);
    setError(null);
    
    try {
      const runs = await fetchOptimizationHistory();
      setRuns(runs);
    } catch (err) {
      setError(err.message || 'An error occurred while fetching optimization history');
      enqueueSnackbar('Failed to load optimization history', { variant: 'error' });
    } finally {
      setLoading(false);
    }
  };

  // Load details of a specific optimization run
  const loadRunDetails = async (runId) => {
    try {
      const run = await fetchOptimizationRunDetails(runId);
      setSelectedRun(run);
      setDetailsDialogOpen(true);
    } catch (err) {
      enqueueSnackbar(`Error: ${err.message || 'Failed to load run details'}`, { variant: 'error' });
    }
  };

  // Delete an optimization run
  const deleteRun = async () => {
    if (!selectedRun) return;
    
    setDeleting(true);
    try {
      await deleteOptimizationRun(selectedRun.id);
      
      // Remove the deleted run from the list
      setRuns(runs.filter(run => run.id !== selectedRun.id));
      enqueueSnackbar('Optimization run deleted successfully', { variant: 'success' });
    } catch (err) {
      enqueueSnackbar(`Error: ${err.message || 'Failed to delete run'}`, { variant: 'error' });
    } finally {
      setDeleting(false);
      setDeleteDialogOpen(false);
      setSelectedRun(null);
    }
  };

  // Open the delete confirmation dialog
  const confirmDelete = (run) => {
    setSelectedRun(run);
    setDeleteDialogOpen(true);
  };
  
  // Format date string
  const formatDate = (dateStr) => {
    try {
      return format(parseISO(dateStr), 'PPp');
    } catch (err) {
      return dateStr || 'Unknown';
    }
  };

  return (
    <Box sx={{ p: 3 }}>
      <Card>
        <CardHeader 
          title="Optimization History" 
          action={
            <Button 
              variant="outlined" 
              color="primary" 
              onClick={loadOptimizationHistory} 
              startIcon={<RestoreOutlined />}
              disabled={loading}
            >
              Refresh
            </Button>
          }
        />
        <Divider />
        <CardContent>
          {error && (
            <Alert severity="error" sx={{ mb: 2 }}>
              {error}
            </Alert>
          )}
          
          {loading ? (
            <Box display="flex" justifyContent="center" my={4}>
              <CircularProgress />
            </Box>
          ) : runs.length === 0 ? (
            <Box textAlign="center" my={4}>
              <Typography variant="body1" color="textSecondary">
                No optimization runs found.
              </Typography>
              <Button 
                variant="contained" 
                color="primary" 
                sx={{ mt: 2 }} 
                onClick={() => router.push('/')}
              >
                Run New Optimization
              </Button>
            </Box>
          ) : (
            <TableContainer component={Paper}>
              <Table>
                <TableHead>
                  <TableRow>
                    <TableCell>ID</TableCell>
                    <TableCell>Session</TableCell>
                    <TableCell>Date</TableCell>
                    <TableCell>Description</TableCell>
                    <TableCell align="right">Actions</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {runs.map(run => (
                    <TableRow key={run.id}>
                      <TableCell>{run.id}</TableCell>
                      <TableCell>
                        <Tooltip title={run.session_id}>
                          <Chip 
                            label={run.session_id.substring(0, 8)}
                            size="small"
                            variant="outlined"
                          />
                        </Tooltip>
                      </TableCell>
                      <TableCell>
                        <Box display="flex" alignItems="center">
                          <AccessTimeOutlined fontSize="small" sx={{ mr: 1, color: 'text.secondary' }} />
                          {formatDate(run.run_date)}
                        </Box>
                      </TableCell>
                      <TableCell>{run.description || <MoreHoriz color="disabled" />}</TableCell>
                      <TableCell align="right">
                        <Tooltip title="View Details">
                          <IconButton onClick={() => loadRunDetails(run.id)} size="small">
                            <Visibility fontSize="small" />
                          </IconButton>
                        </Tooltip>
                        <Tooltip title="Delete Run">
                          <IconButton onClick={() => confirmDelete(run)} size="small" color="error">
                            <DeleteOutline fontSize="small" />
                          </IconButton>
                        </Tooltip>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </TableContainer>
          )}
        </CardContent>
      </Card>

      {/* Delete Confirmation Dialog */}
      <Dialog open={deleteDialogOpen} onClose={() => setDeleteDialogOpen(false)}>
        <DialogTitle>Confirm Deletion</DialogTitle>
        <DialogContent>
          <DialogContentText>
            Are you sure you want to delete this optimization run? This action cannot be undone.
          </DialogContentText>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setDeleteDialogOpen(false)} disabled={deleting}>
            Cancel
          </Button>
          <Button 
            onClick={deleteRun} 
            color="error" 
            variant="contained" 
            disabled={deleting} 
            startIcon={deleting && <CircularProgress size={20} color="inherit" />}
          >
            {deleting ? 'Deleting...' : 'Delete'}
          </Button>
        </DialogActions>
      </Dialog>

      {/* Run Details Dialog */}
      <Dialog 
        open={detailsDialogOpen} 
        onClose={() => setDetailsDialogOpen(false)}
        fullWidth
        maxWidth="md"
      >
        {selectedRun && (
          <>
            <DialogTitle>
              Optimization Run Details
              <Typography variant="subtitle2" color="textSecondary">
                ID: {selectedRun.id} | Session: {selectedRun.session_id}
              </Typography>
            </DialogTitle>
            <DialogContent dividers>
              <Grid container spacing={2}>
                <Grid item xs={12}>
                  <Typography variant="subtitle1">Run Information</Typography>
                  <Box sx={{ ml: 2, mt: 1 }}>
                    <Typography variant="body2">
                      <strong>Date:</strong> {formatDate(selectedRun.run_date)}
                    </Typography>
                    {selectedRun.description && (
                      <Typography variant="body2">
                        <strong>Description:</strong> {selectedRun.description}
                      </Typography>
                    )}
                  </Box>
                </Grid>
                
                <Grid item xs={12}>
                  <Typography variant="subtitle1">Constraints</Typography>
                  <Box sx={{ ml: 2, mt: 1 }}>
                    {selectedRun.constraints && Object.entries(selectedRun.constraints).map(([key, value]) => (
                      value !== null && (
                        <Typography variant="body2" key={key}>
                          <strong>{key}:</strong> {JSON.stringify(value)}
                        </Typography>
                      )
                    ))}
                  </Box>
                </Grid>
                
                <Grid item xs={12}>
                  <Typography variant="subtitle1">Strategies</Typography>
                  <Box sx={{ ml: 2, mt: 1 }}>
                    {selectedRun.strategies && selectedRun.strategies.map(strategy => (
                      <Card key={strategy.id} variant="outlined" sx={{ mb: 2 }}>
                        <CardContent>
                          <Typography variant="h6">{strategy.strategy_name}</Typography>
                          <Grid container spacing={2}>
                            <Grid item xs={6}>
                              <Typography variant="subtitle2">Metrics</Typography>
                              {strategy.metrics && Object.entries(strategy.metrics).map(([key, value]) => (
                                <Typography variant="body2" key={key}>
                                  <strong>{key}:</strong> {typeof value === 'number' ? value.toFixed(2) : JSON.stringify(value)}
                                </Typography>
                              ))}
                            </Grid>
                            <Grid item xs={6}>
                              <Typography variant="subtitle2">Selected Sites</Typography>
                              <Typography variant="body2">
                                {strategy.sites ? `${strategy.sites.length} sites selected` : 'No sites data'}
                              </Typography>
                            </Grid>
                          </Grid>
                        </CardContent>
                      </Card>
                    ))}
                  </Box>
                </Grid>
              </Grid>
            </DialogContent>
            <DialogActions>
              <Button onClick={() => setDetailsDialogOpen(false)}>
                Close
              </Button>
            </DialogActions>
          </>
        )}
      </Dialog>
    </Box>
  );
};

export default OptimizationHistory;
