import os
import subprocess
import sys
import time
import signal
import atexit
from typing import List
import webbrowser

# Store process references to terminate them gracefully
processes = []

def run_command(command: List[str], cwd=None, env=None) -> subprocess.Popen:
    """Run a command in a subprocess and return the process."""
    if sys.platform == 'win32':
        # On Windows, we need to use shell=True to run npm commands
        process = subprocess.Popen(
            " ".join(command),
            cwd=cwd,
            env=env,
            shell=True
        )
    else:
        # On Unix-like systems
        process = subprocess.Popen(
            command,
            cwd=cwd,
            env=env
        )
    processes.append(process)
    return process

def cleanup():
    """Clean up all processes on exit."""
    print("\nShutting down all services...")
    for process in processes:
        if process.poll() is None:  # If process is still running
            try:
                if sys.platform == 'win32':
                    process.send_signal(signal.CTRL_C_EVENT)
                else:
                    process.send_signal(signal.SIGINT)
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
    print("All services stopped.")

def start_backend():
    """Start the backend FastAPI server."""
    print("Starting backend service...")
    root_dir = os.path.dirname(os.path.abspath(__file__))
    backend_dir = os.path.join(root_dir, 'backend')
    
    # Create a copy of environment variables and ensure Python path includes the root directory
    env = os.environ.copy()
    python_path = env.get('PYTHONPATH', '')
    if python_path:
        env['PYTHONPATH'] = f"{root_dir}:{python_path}"
    else:
        env['PYTHONPATH'] = root_dir
    
    # Use uv run if available, otherwise fall back to python -m uvicorn
    if os.path.exists(os.path.join(os.path.dirname(sys.executable), "uv")):
        backend_cmd = [os.path.join(os.path.dirname(sys.executable), "uv"), "run", "-m", "uvicorn", "app:app", "--reload", "--port", "8000"]
    else:
        backend_cmd = [sys.executable, "-m", "uvicorn", "app:app", "--reload", "--port", "8000"]
    
    # Run backend
    backend_process = run_command(backend_cmd, cwd=backend_dir, env=env)
    print("Backend started on http://localhost:8000")
    return backend_process

def start_frontend():
    """Start the frontend Next.js server."""
    print("Starting frontend service...")
    frontend_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'frontend')
    
    # Check if we should use npm or yarn
    npm_cmd = "npm"
    if os.path.exists(os.path.join(frontend_dir, "yarn.lock")):
        npm_cmd = "yarn"
    
    frontend_cmd = [npm_cmd, "run", "dev"]
    env = os.environ.copy()
    
    # Run frontend
    frontend_process = run_command(frontend_cmd, cwd=frontend_dir, env=env)
    print("Frontend started on http://localhost:3000")
    return frontend_process

def main():
    """Start both frontend and backend services."""
    print("Starting Site360AI Planning application...")
    
    # Register cleanup handler
    atexit.register(cleanup)
    signal.signal(signal.SIGINT, lambda sig, frame: sys.exit(0))
    signal.signal(signal.SIGTERM, lambda sig, frame: sys.exit(0))
    
    try:
        # Start backend first
        backend_process = start_backend()
        
        # Wait for backend to initialize
        time.sleep(3)
        
        # Start frontend
        frontend_process = start_frontend()
        
        # Open the application in a browser after a brief delay
        time.sleep(3)
        print("\n🚀 Opening application in web browser...")
        webbrowser.open('http://localhost:3000')
        
        # Wait for processes to finish
        backend_process.wait()
        frontend_process.wait()
    
    except KeyboardInterrupt:
        print("\nReceived keyboard interrupt. Shutting down...")
        sys.exit(0)
    except Exception as e:
        print(f"\nError occurred: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
