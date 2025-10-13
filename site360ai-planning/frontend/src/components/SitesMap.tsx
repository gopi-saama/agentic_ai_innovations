import React, { useEffect, useState } from 'react';
import { Card, Form } from 'react-bootstrap';
import { Site } from '@/types';
import dynamic from 'next/dynamic';

// Import Leaflet dynamically to avoid SSR issues
const MapContainer = dynamic(
  () => import('react-leaflet').then(mod => mod.MapContainer),
  { ssr: false }
);
const TileLayer = dynamic(
  () => import('react-leaflet').then(mod => mod.TileLayer),
  { ssr: false }
);
const Marker = dynamic(
  () => import('react-leaflet').then(mod => mod.Marker),
  { ssr: false }
);
const Popup = dynamic(
  () => import('react-leaflet').then(mod => mod.Popup),
  { ssr: false }
);

interface SitesMapProps {
  allSites: Site[];
  selectedSites: Site[];
}

const SitesMap: React.FC<SitesMapProps> = ({ allSites, selectedSites }) => {
  const [showAllSites, setShowAllSites] = useState(false);
  const [isMounted, setIsMounted] = useState(false);

  // Set mounted state after component mounts to avoid SSR issues with Leaflet
  useEffect(() => {
    setIsMounted(true);
  }, []);

  // Helper function to extract coordinates from a site
  const getCoordinates = (site: Site): [number, number] => {
    if (!site.coordinates) {
      return [0, 0]; // Default coordinates if none provided
    }
    
    if (site.coordinates.latitude !== undefined && site.coordinates.longitude !== undefined) {
      return [site.coordinates.latitude, site.coordinates.longitude];
    } else if (site.coordinates.lat !== undefined && site.coordinates.lng !== undefined) {
      return [site.coordinates.lat, site.coordinates.lng];
    }
    
    return [0, 0]; // Default coordinates if none provided
  };

  // Sites to display based on the toggle
  const sitesToDisplay = showAllSites ? allSites : selectedSites;

  if (!isMounted) {
    return (
      <Card className="shadow-sm mb-4">
        <Card.Header className="bg-light d-flex justify-content-between align-items-center">
          <h5 className="card-title mb-0">Sites Map</h5>
          <Form>
            <Form.Check
              type="switch"
              id="show-all-sites"
              label="Show All Sites"
              checked={showAllSites}
              onChange={(e) => setShowAllSites(e.target.checked)}
            />
          </Form>
        </Card.Header>
        <Card.Body>
          <div style={{ height: '400px', width: '100%' }}>
            <p className="text-center">Loading map...</p>
          </div>
        </Card.Body>
      </Card>
    );
  }

  return (
    <Card className="shadow-sm mb-4">
      <Card.Header className="bg-light d-flex justify-content-between align-items-center">
        <h5 className="card-title mb-0">Sites Map</h5>
        <Form>
          <Form.Check
            type="switch"
            id="show-all-sites"
            label="Show All Sites"
            checked={showAllSites}
            onChange={(e) => setShowAllSites(e.target.checked)}
          />
        </Form>
      </Card.Header>
      <Card.Body>
        <div className="sites-map-container">
          <MapContainer
            center={[20, 0]}
            zoom={2}
            style={{ height: '400px', width: '100%' }}
            minZoom={2}
          >
            <TileLayer
              url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
              attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'
            />
            {sitesToDisplay
              .filter(site => site.coordinates)
              .map(site => {
                const [lat, lng] = getCoordinates(site);
                if (lat === 0 && lng === 0) return null;
                
                return (
                  <Marker
                    key={site.id}
                    position={[lat, lng]}
                  >
                    <Popup>
                      <h5>{site.name}</h5>
                      <p>{site.country}, {site.region}</p>
                      <p>Enrollment capacity: {site.enrollment_capacity || 'N/A'}</p>
                    </Popup>
                  </Marker>
                );
              })
            }
          </MapContainer>
        </div>
      </Card.Body>
    </Card>
  );
};

export default SitesMap;
