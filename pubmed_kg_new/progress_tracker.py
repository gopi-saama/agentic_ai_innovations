import os
import mmap
import struct
import logging

class MmapProgressTracker:
    """Progress tracker using memory-mapped files for efficient I/O."""
    
    FORMAT = '255s20s'  # file name (255 bytes), PMID (20 bytes)
    SIZE = struct.calcsize(FORMAT)
    
    def __init__(self, progress_file="progress.mmap"):
        self.progress_file = progress_file
        self.current_file = None
        self.current_pmid = None
        self.mm = None
        self.file_obj = None
        self._initialize_mmap()
        
    def _initialize_mmap(self):
        """Initialize or open the memory-mapped file."""
        exists = os.path.exists(self.progress_file)
        
        if not exists:
            with open(self.progress_file, "wb") as f:
                f.write(b'\0' * self.SIZE)
        
        self.file_obj = open(self.progress_file, "r+b")
        self.mm = mmap.mmap(self.file_obj.fileno(), self.SIZE)
        
        if exists:
            self.load()
    
    def load(self):
        """Load progress data from the memory-mapped file."""
        try:
            self.mm.seek(0)
            raw_file, raw_pmid = struct.unpack(self.FORMAT, self.mm.read(self.SIZE))
            file_str = raw_file.decode('utf-8').rstrip('\0')
            pmid_str = raw_pmid.decode('utf-8').rstrip('\0')
            
            if file_str:
                self.current_file = file_str
                self.current_pmid = pmid_str
                logging.info(f"Loaded progress: file={self.current_file}, pmid={self.current_pmid}")
        except Exception as e:
            logging.error(f"Error loading progress from mmap file: {e}")
            self.current_file = None
            self.current_pmid = None
    
    def update(self, file_name, pmid):
        """Update progress by writing directly to memory-mapped region."""
        if self.current_file != file_name or self.current_pmid != pmid:
            self.current_file = file_name
            self.current_pmid = pmid
            
            try:
                self.mm.seek(0)
                file_bytes = file_name.encode('utf-8').ljust(255, b'\0')[:255]
                pmid_bytes = pmid.encode('utf-8').ljust(20, b'\0')[:20]
                self.mm.write(struct.pack(self.FORMAT, file_bytes, pmid_bytes))
                self.mm.flush()
                os.fsync(self.file_obj.fileno())
            except Exception as e:
                logging.error(f"Error updating mmap progress file: {e}")
    
    def clear(self):
        """Clear progress tracking."""
        self.current_file = None
        self.current_pmid = None
        try:
            self.mm.seek(0)
            self.mm.write(b'\0' * self.SIZE)
            self.mm.flush()
            os.fsync(self.file_obj.fileno())
        except Exception as e:
            logging.error(f"Error clearing mmap file: {e}")

    def __del__(self):
        """Clean up resources when object is destroyed."""
        if self.mm:
            self.mm.close()
        if self.file_obj:
            self.file_obj.close()
