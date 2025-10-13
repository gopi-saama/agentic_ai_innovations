import React from 'react';
import Head from 'next/head';
import { Container, Navbar } from 'react-bootstrap';
import OptimizationHistory from '@/components/OptimizationHistory';
import Link from 'next/link';

export default function HistoryPage() {
  return (
    <>
      <Head>
        <title>Optimization History - Site360AI Planning</title>
        <meta name="description" content="View and manage optimization run history" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <link rel="icon" href="/favicon.ico" />
      </Head>

      <Navbar bg="primary" variant="dark">
        <Container>
          <Navbar.Brand href="/">
            <span className="fw-bold">Site360AI</span> Planning
          </Navbar.Brand>
          <Navbar.Toggle />
          <Navbar.Collapse className="justify-content-end">
            <Link href="/" className="btn btn-outline-light me-2">Home</Link>
          </Navbar.Collapse>
        </Container>
      </Navbar>

      <Container fluid className="mt-4 mb-5">
        <OptimizationHistory />
      </Container>

      <footer className="footer mt-auto py-3 bg-light">
        <Container className="text-center">
          <span className="text-muted">Site360AI Planning © 2025</span>
        </Container>
      </footer>
    </>
  );
}
