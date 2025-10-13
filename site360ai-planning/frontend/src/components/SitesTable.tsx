import React, { useState, useEffect, useMemo } from 'react';
import { Card, Table, Pagination, Form, InputGroup, Button } from 'react-bootstrap';
import { Site } from '@/types';
import { formatNumber } from '@/utils/formatters';

interface SitesTableProps {
  sites: Site[];
}

const SitesTable: React.FC<SitesTableProps> = ({ sites }) => {
  // Search filter
  const [searchTerm, setSearchTerm] = useState('');
  // Initialize from localStorage or use defaults
  const [currentPage, setCurrentPage] = useState(1);
  const [itemsPerPage, setItemsPerPage] = useState(10);
  
  // Reset to first page when sites change or items per page changes
  // Also reset to default items per page when sites are cleared
  useEffect(() => {
    setCurrentPage(1);
    
    // If sites were cleared (meaning optimization results were cleared)
    // also reset items per page to default (10)
    if (sites.length === 0) {
      setItemsPerPage(10);
      setSearchTerm('');
      
      // Clear localStorage to completely reset the table state
      if (typeof window !== 'undefined') {
        localStorage.removeItem('sitesTableItemsPerPage');
      }
    }
  }, [sites, itemsPerPage]);
  
  // Load items per page preference from localStorage on initial render
  useEffect(() => {
    // Only access localStorage on the client side
    if (typeof window !== 'undefined') {
      const savedItemsPerPage = localStorage.getItem('sitesTableItemsPerPage');
      if (savedItemsPerPage) {
        setItemsPerPage(parseInt(savedItemsPerPage, 10));
      }
    }
  }, []); // Empty dependency array means this runs once on mount
  
  // Save items per page preference to localStorage when it changes
  useEffect(() => {
    if (typeof window !== 'undefined') {
      localStorage.setItem('sitesTableItemsPerPage', itemsPerPage.toString());
    }
  }, [itemsPerPage]);
  
  // Filter sites based on search term
  const filteredSites = useMemo(() => {
    if (!searchTerm.trim()) return sites;
    
    const searchTermLower = searchTerm.toLowerCase();
    return sites.filter(site => 
      site.name.toLowerCase().includes(searchTermLower) || 
      site.country.toLowerCase().includes(searchTermLower) || 
      site.region.toLowerCase().includes(searchTermLower)
    );
  }, [sites, searchTerm]);
  
  // Calculate pagination values
  const indexOfLastSite = currentPage * itemsPerPage;
  const indexOfFirstSite = indexOfLastSite - itemsPerPage;
  const currentSites = filteredSites.slice(indexOfFirstSite, indexOfLastSite);
  const totalPages = Math.ceil(filteredSites.length / itemsPerPage);
  
  // Handle page change
  const handlePageChange = (pageNumber: number) => setCurrentPage(pageNumber);
  
  // Handle items per page change
  const handleItemsPerPageChange = (e: React.ChangeEvent<HTMLSelectElement>) => {
    const newValue = Number(e.target.value);
    setItemsPerPage(newValue);
  };
  return (
    <Card className="shadow-sm mb-4">
      <Card.Header className="bg-light">
        <div className="d-flex justify-content-between align-items-center">
          <h5 className="card-title mb-0">Site Details</h5>
          <InputGroup size="sm" style={{ width: '250px' }}>
            <InputGroup.Text>
              <i className="bi bi-search"></i>
            </InputGroup.Text>
            <Form.Control
              placeholder="Search sites..."
              value={searchTerm}
              onChange={(e) => {
                setSearchTerm(e.target.value);
                setCurrentPage(1);
              }}
            />
            {searchTerm && (
              <Button 
                variant="outline-secondary"
                onClick={() => setSearchTerm('')}
              >
                ×
              </Button>
            )}
          </InputGroup>
        </div>
      </Card.Header>
      <Card.Body>
        <div className="table-responsive">
          <Table striped hover>
            <thead>
              <tr>
                <th>Name</th>
                <th>Country</th>
                <th>Region</th>
                <th>Enrollment</th>
              </tr>
            </thead>
            <tbody>
              {filteredSites.length === 0 ? (
                <tr>
                  <td colSpan={4} className="text-center py-3">
                    <p className="text-muted">
                      {sites.length === 0 ? 
                        "Select a strategy to view sites" : 
                        "No sites match your search criteria"}
                    </p>
                  </td>
                </tr>
              ) : (
                currentSites.map((site) => (
                  <tr key={site.id}>
                    <td>{site.name}</td>
                    <td>{site.country}</td>
                    <td>{site.region}</td>
                    <td>{site.enrollment_capacity ? formatNumber(site.enrollment_capacity) : 'N/A'}</td>
                  </tr>
                ))
              )}
            </tbody>
          </Table>
        </div>
        
        {filteredSites.length > 0 && (
          <div className="d-flex justify-content-between align-items-center mt-3">
            <div className="d-flex align-items-center">
              <div className="text-muted me-3">
                Showing {Math.min(indexOfFirstSite + 1, filteredSites.length)}-{Math.min(indexOfLastSite, filteredSites.length)} of {filteredSites.length} {searchTerm ? 'filtered' : ''} sites
              </div>
              <Form.Select 
                size="sm" 
                value={itemsPerPage} 
                onChange={handleItemsPerPageChange}
                style={{ width: '80px' }}
              >
                <option value={5}>5</option>
                <option value={10}>10</option>
                <option value={20}>20</option>
                <option value={50}>50</option>
              </Form.Select>
              <span className="ms-2 text-muted small">per page</span>
            </div>
            
            {totalPages > 1 && (
              <Pagination>
                <Pagination.First onClick={() => handlePageChange(1)} disabled={currentPage === 1} />
                <Pagination.Prev onClick={() => handlePageChange(currentPage - 1)} disabled={currentPage === 1} />
                
                {/* Show page numbers */}
                {Array.from({ length: Math.min(5, totalPages) }, (_, i) => {
                  let pageNum;
                  if (totalPages <= 5) {
                    pageNum = i + 1;
                  } else if (currentPage <= 3) {
                    pageNum = i + 1;
                  } else if (currentPage >= totalPages - 2) {
                    pageNum = totalPages - 4 + i;
                  } else {
                    pageNum = currentPage - 2 + i;
                  }
                  
                  return (
                    <Pagination.Item 
                      key={pageNum} 
                      active={pageNum === currentPage}
                      onClick={() => handlePageChange(pageNum)}
                    >
                      {pageNum}
                    </Pagination.Item>
                  );
                })}
                
                <Pagination.Next onClick={() => handlePageChange(currentPage + 1)} disabled={currentPage === totalPages} />
                <Pagination.Last onClick={() => handlePageChange(totalPages)} disabled={currentPage === totalPages} />
              </Pagination>
            )}
          </div>
        )}
      </Card.Body>
    </Card>
  );
};

export default SitesTable;
