/**
 * Utility functions for API calls
 */

const API_BASE_URL = process.env.REACT_APP_API_BASE_URL || '';

/**
 * Fetch data from the API with error handling
 * 
 * @param {string} endpoint - API endpoint to call
 * @param {Object} options - Fetch options
 * @returns {Promise<Object>} - API response data
 */
export const fetchApi = async (endpoint, options = {}) => {
  const url = `${API_BASE_URL}${endpoint}`;
  
  // Set default headers
  const defaultHeaders = {
    'Content-Type': 'application/json'
  };
  
  // Merge options with defaults
  const fetchOptions = {
    ...options,
    headers: {
      ...defaultHeaders,
      ...(options.headers || {})
    }
  };
  
  // Convert body to JSON string if needed
  if (fetchOptions.body && typeof fetchOptions.body === 'object') {
    fetchOptions.body = JSON.stringify(fetchOptions.body);
  }
  
  try {
    const response = await fetch(url, fetchOptions);
    
    // Try to parse response as JSON
    let data;
    const contentType = response.headers.get('content-type');
    if (contentType && contentType.includes('application/json')) {
      data = await response.json();
    } else {
      // If not JSON, return text
      data = await response.text();
    }
    
    // Check if response is OK
    if (!response.ok) {
      // Create error with response data
      const error = new Error(data.error || response.statusText || 'API request failed');
      error.status = response.status;
      error.data = data;
      throw error;
    }
    
    return data;
  } catch (error) {
    // Enhance error with additional context if needed
    if (!error.status) {
      error.message = `Network error: ${error.message}`;
    }
    
    // Re-throw the error for the caller to handle
    throw error;
  }
};

/**
 * Shorthand for GET requests
 * 
 * @param {string} endpoint - API endpoint
 * @param {Object} options - Additional fetch options
 * @returns {Promise<Object>} - API response data
 */
export const getApi = (endpoint, options = {}) => {
  return fetchApi(endpoint, {
    ...options,
    method: 'GET'
  });
};

/**
 * Shorthand for POST requests
 * 
 * @param {string} endpoint - API endpoint
 * @param {Object} data - Request body data
 * @param {Object} options - Additional fetch options
 * @returns {Promise<Object>} - API response data
 */
export const postApi = (endpoint, data, options = {}) => {
  return fetchApi(endpoint, {
    ...options,
    method: 'POST',
    body: data
  });
};

/**
 * Shorthand for PUT requests
 * 
 * @param {string} endpoint - API endpoint
 * @param {Object} data - Request body data
 * @param {Object} options - Additional fetch options
 * @returns {Promise<Object>} - API response data
 */
export const putApi = (endpoint, data, options = {}) => {
  return fetchApi(endpoint, {
    ...options,
    method: 'PUT',
    body: data
  });
};

/**
 * Shorthand for DELETE requests
 * 
 * @param {string} endpoint - API endpoint
 * @param {Object} options - Additional fetch options
 * @returns {Promise<Object>} - API response data
 */
export const deleteApi = (endpoint, options = {}) => {
  return fetchApi(endpoint, {
    ...options,
    method: 'DELETE'
  });
};
