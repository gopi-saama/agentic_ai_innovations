import type { NextApiRequest, NextApiResponse } from 'next';
import httpProxy from 'http-proxy';

// Initialize the proxy server
const proxy = httpProxy.createProxyServer();

// Disable body parsing, we'll forward the raw request body to the API
export const config = {
  api: {
    bodyParser: false,
  },
};

/**
 * API route handler to proxy all API requests to the backend
 */
export default function handler(
  req: NextApiRequest,
  res: NextApiResponse
) {
  return new Promise<void>((resolve, reject) => {
    // Get the path parameter from the request
    const { path } = req.query;
    
    // Rewrite the URL path
    const targetUrl = `${process.env.API_PROXY_URL || 'http://localhost:8000'}/api/${Array.isArray(path) ? path.join('/') : path}`;
    
    // Proxy the request to the backend API
    proxy.web(req, res, 
      { 
        target: targetUrl,
        changeOrigin: true,
        autoRewrite: false,
        ignorePath: true,
      }, 
      (err) => {
        if (err) {
          console.error('API proxy error:', err);
          
          // Send a JSON error response if proxy fails
          if (!res.headersSent) {
            res.status(500).json({ 
              success: false, 
              error: 'API proxy error' 
            });
          }
          
          return reject(err);
        }
        resolve();
      }
    );
  });
}
