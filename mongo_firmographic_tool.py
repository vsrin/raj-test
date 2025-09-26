#!/usr/bin/env python3
"""
Blueprint-Compliant MongoDB Firmographic Data Fetcher Tool
Connects to MongoDB and retrieves firmographic data for specified case_id(s)
"""

import logging
import json
from typing import Optional, Dict, Any, List, Union
from contextlib import contextmanager

# Blueprint Base Tool Import Pattern
try:
    from Blueprint.Templates.Tools.python_base_tool import BaseTool
except ImportError:
    from tool_py_base_class import BaseTool

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class MongoFirmographicTool(BaseTool):
    """
    Blueprint-compliant tool for fetching firmographic data from MongoDB.
    
    Retrieves firmographic data for given case_id(s) from the Submission_Intake database.
    Supports both single and multiple case_id queries with comprehensive error handling.
    """
    
    # REQUIRED STUDIO METADATA
    name = "MongoFirmographicTool"
    description = "Fetches firmographic data from MongoDB Submission_Intake database for specified case_id(s). Returns company information including name, address, website, SIC codes, and target dates. Supports both single and batch queries."
    requires_env_vars = [
        "MONGODB_CONNECTION_STRING: MongoDB connection string (e.g., mongodb+srv://user:pass@cluster.mongodb.net/)"
    ]
    dependencies = [("pymongo", "pymongo")]
    uses_llm = False
    default_llm_model = None
    default_system_instructions = None
    structured_output = True
    
    # INPUT/OUTPUT SCHEMAS
    input_schema = {
        "type": "object",
        "properties": {
            "case_id": {
                "type": ["string", "array"],
                "description": "Single case_id (string) or multiple case_ids (array of strings) to fetch firmographic data for",
                "examples": ["SUB0010085", ["SUB0010085", "SUB0010086"]]
            },
            "database_name": {
                "type": "string",
                "description": "Name of the MongoDB database to query",
                "default": "Submission_Intake"
            },
            "collection_name": {
                "type": "string",
                "description": "Specific collection name to search in (optional - will auto-detect if not provided)",
                "default": None
            }
        },
        "required": ["case_id"]
    }
    
    output_schema = {
        "type": "object",
        "properties": {
            "success": {
                "type": "boolean",
                "description": "Whether the operation completed successfully"
            },
            "data": {
                "type": "object",
                "description": "Retrieved firmographic data",
                "properties": {
                    "case_id": {"type": "string", "description": "The case identifier"},
                    "company_name": {"type": ["string", "null"], "description": "Company name"},
                    "address_1": {"type": ["string", "null"], "description": "Primary address line"},
                    "address_2": {"type": ["string", "null"], "description": "Secondary address line"},
                    "city": {"type": ["string", "null"], "description": "City"},
                    "state": {"type": ["string", "null"], "description": "State"},
                    "website": {"type": ["string", "null"], "description": "Company website"},
                    "quote_target_date": {"type": ["string", "null"], "description": "Target date for quote"},
                    "primary_sic": {"type": ["string", "null"], "description": "Primary SIC code"},
                    "primary_naics_2017": {"type": ["string", "null"], "description": "Primary NAICS 2017 code"}
                }
            },
            "batch_data": {
                "type": "object",
                "description": "For multiple case_ids, contains results keyed by case_id"
            },
            "records_found": {
                "type": "integer",
                "description": "Number of records successfully retrieved"
            },
            "error": {
                "type": "string",
                "description": "Error message if operation failed"
            },
            "warnings": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Any warning messages encountered"
            }
        },
        "required": ["success"]
    }
    
    # STUDIO CONFIGURATION
    config = {
        "timeout_seconds": 30,
        "max_batch_size": 100,
        "retry_attempts": 3
    }
    direct_to_user = False
    respond_back_to_agent = True
    response_type = "json"
    call_back_url = None
    database_config_uri = "MONGODB_CONNECTION_STRING"
    
    # BUSINESS RULES AND CONFIGURATION
    _business_rules = {
        "default_database": "Submission_Intake",
        "possible_collections": ["submissions", "submission_data", "cases", "firmographics"],
        "firmographic_path": ["submission_data", "Common", "Firmographics"],
        "max_batch_size": 100
    }
    
    _field_mappings = {
        "company_name": "company_name",
        "address_1": "address_1", 
        "address_2": "address_2",
        "city": "city",
        "state": "state",
        "website": "website",
        "quote_target_date": "quote_target_date",
        "primary_sic": "primary_sic",
        "primary_naics_2017": "primary_naics_2017"
    }
    
    def __init__(self, connection_string: Optional[str] = None):
        """
        Initialize the MongoDB Firmographic Tool.
        
        Args:
            connection_string (str, optional): MongoDB connection string.
                                             If not provided, will use environment variable.
        """
        super().__init__()
        self.connection_string = connection_string
        self.client = None
        self.db = None
        self._warnings = []
        
    def __enter__(self):
        """Context manager entry."""
        return self
        
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit with cleanup."""
        self.close()
        
    def __del__(self):
        """Destructor with cleanup."""
        self.close()
        
    def close(self):
        """Close MongoDB connection and cleanup resources."""
        if self.client:
            try:
                self.client.close()
                logger.info("MongoDB connection closed")
            except Exception as e:
                logger.warning(f"Error closing MongoDB connection: {e}")
            finally:
                self.client = None
                self.db = None
    
    def run_sync(self, **kwargs) -> Dict[str, Any]:
        """
        Main execution method that retrieves firmographic data from MongoDB.
        
        Args:
            **kwargs: Parameters matching the input_schema
                - case_id: Single case_id string or list of case_ids
                - database_name: MongoDB database name (optional)
                - collection_name: MongoDB collection name (optional)
                
        Returns:
            Dict matching the output_schema
        """
        try:
            # Reset warnings for each run
            self._warnings = []
            
            # Input validation
            case_id = kwargs.get('case_id')
            database_name = kwargs.get('database_name', self._business_rules['default_database'])
            collection_name = kwargs.get('collection_name')
            
            if not case_id:
                return self._create_error_response("case_id parameter is required")
            
            # Normalize case_id to handle both single and batch requests
            is_batch = isinstance(case_id, list)
            case_ids = case_id if is_batch else [case_id]
            
            # Validate batch size
            if len(case_ids) > self._business_rules['max_batch_size']:
                return self._create_error_response(
                    f"Batch size {len(case_ids)} exceeds maximum allowed size of {self._business_rules['max_batch_size']}"
                )
            
            # Connect to MongoDB
            if not self._connect_to_mongodb(database_name):
                return self._create_error_response("Failed to connect to MongoDB")
            
            # Determine collection to search
            target_collection = self._get_target_collection(collection_name)
            if not target_collection:
                return self._create_error_response("No suitable collection found in database")
            
            # Fetch data
            if is_batch:
                results = self._fetch_batch_firmographic_data(case_ids, target_collection)
                return self._create_batch_success_response(results, case_ids)
            else:
                result = self._fetch_single_firmographic_data(case_ids[0], target_collection)
                return self._create_single_success_response(result, case_ids[0])
                
        except Exception as e:
            logger.error(f"Error in run_sync: {e}", exc_info=True)
            return self._create_error_response(f"Unexpected error: {str(e)}")
        finally:
            # Always cleanup
            self.close()
    
    def _connect_to_mongodb(self, database_name: str) -> bool:
        """
        Establish connection to MongoDB.
        
        Args:
            database_name (str): Name of the database to connect to
            
        Returns:
            bool: True if connection successful, False otherwise
        """
        try:
            import pymongo
            from pymongo import MongoClient
            
            # Get connection string from environment if not provided
            if not self.connection_string:
                import os
                self.connection_string = os.getenv('MONGODB_CONNECTION_STRING')
                
            if not self.connection_string:
                logger.error("MongoDB connection string not found in environment variables")
                return False
            
            # Establish connection
            self.client = MongoClient(
                self.connection_string,
                serverSelectionTimeoutMS=self.config['timeout_seconds'] * 1000
            )
            self.db = self.client[database_name]
            
            # Test connection
            self.client.admin.command('ping')
            logger.info(f"Successfully connected to MongoDB database: {database_name}")
            return True
            
        except ImportError:
            logger.error("pymongo library not installed. Please install with: pip install pymongo")
            return False
        except Exception as e:
            logger.error(f"Failed to connect to MongoDB: {e}")
            return False
    
    def _get_target_collection(self, collection_name: Optional[str]) -> Optional[str]:
        """
        Determine the target collection to search in.
        
        Args:
            collection_name (str, optional): Specific collection name if provided
            
        Returns:
            str or None: Collection name to use, or None if none found
        """
        try:
            available_collections = self.db.list_collection_names()
            logger.info(f"Available collections: {available_collections}")
            
            if collection_name:
                if collection_name in available_collections:
                    return collection_name
                else:
                    self._warnings.append(f"Specified collection '{collection_name}' not found")
            
            # Try common collection names
            for name in self._business_rules['possible_collections']:
                if name in available_collections:
                    logger.info(f"Using collection: {name}")
                    return name
            
            # Use first available collection as fallback
            if available_collections:
                fallback_collection = available_collections[0]
                self._warnings.append(f"Using fallback collection: {fallback_collection}")
                return fallback_collection
                
            return None
            
        except Exception as e:
            logger.error(f"Error determining target collection: {e}")
            return None
    
    def _fetch_single_firmographic_data(self, case_id: str, collection_name: str) -> Optional[Dict[str, Any]]:
        """
        Fetch firmographic data for a single case_id.
        
        Args:
            case_id (str): The case_id to search for
            collection_name (str): Collection to search in
            
        Returns:
            Dict or None: Firmographic data if found, None otherwise
        """
        try:
            collection = self.db[collection_name]
            logger.info(f"Searching for case_id '{case_id}' in collection '{collection_name}'")
            
            # Search for document
            query = {"case_id": case_id}
            document = collection.find_one(query)
            
            if document:
                return self._extract_firmographic_data(document)
            else:
                logger.warning(f"No document found with case_id: {case_id}")
                return None
                
        except Exception as e:
            logger.error(f"Error fetching data for case_id '{case_id}': {e}")
            return None
    
    def _fetch_batch_firmographic_data(self, case_ids: List[str], collection_name: str) -> Dict[str, Optional[Dict[str, Any]]]:
        """
        Fetch firmographic data for multiple case_ids.
        
        Args:
            case_ids (List[str]): List of case_ids to search for
            collection_name (str): Collection to search in
            
        Returns:
            Dict: Dictionary with case_id as key and firmographic data as value
        """
        results = {}
        
        try:
            collection = self.db[collection_name]
            logger.info(f"Batch searching for {len(case_ids)} case_ids in collection '{collection_name}'")
            
            # Use MongoDB $in operator for efficient batch query
            query = {"case_id": {"$in": case_ids}}
            documents = collection.find(query)
            
            # Process found documents
            found_case_ids = set()
            for document in documents:
                case_id = document.get('case_id')
                if case_id:
                    results[case_id] = self._extract_firmographic_data(document)
                    found_case_ids.add(case_id)
            
            # Add None entries for not found case_ids
            for case_id in case_ids:
                if case_id not in found_case_ids:
                    results[case_id] = None
                    logger.warning(f"No document found with case_id: {case_id}")
                    
        except Exception as e:
            logger.error(f"Error in batch fetch: {e}")
            # Return partial results with None for errors
            for case_id in case_ids:
                if case_id not in results:
                    results[case_id] = None
        
        return results
    
    def _extract_firmographic_data(self, document: Dict) -> Dict[str, Any]:
        """
        Extract firmographic data from MongoDB document.
        
        Args:
            document (Dict): The full document from MongoDB
            
        Returns:
            Dict: Extracted firmographic data
        """
        try:
            # Navigate to firmographic data using business rules path
            data = document
            for path_element in self._business_rules['firmographic_path']:
                data = data.get(path_element, {})
                if not isinstance(data, dict):
                    data = {}
                    break
            
            # Extract firmographic fields using field mappings
            firmographic_info = {
                'case_id': document.get('case_id')
            }
            
            for source_field, target_field in self._field_mappings.items():
                value = data.get(source_field)
                # Convert to string if not None and not already a string
                if value is not None and not isinstance(value, str):
                    value = str(value)
                firmographic_info[target_field] = value
            
            return firmographic_info
            
        except Exception as e:
            logger.error(f"Error extracting firmographic data: {e}")
            return {
                'case_id': document.get('case_id'),
                'error': f"Data extraction failed: {str(e)}"
            }
    
    def _create_single_success_response(self, data: Optional[Dict[str, Any]], case_id: str) -> Dict[str, Any]:
        """Create success response for single case_id query."""
        if data:
            return {
                "success": True,
                "data": data,
                "records_found": 1,
                "warnings": self._warnings
            }
        else:
            return {
                "success": True,
                "data": None,
                "records_found": 0,
                "error": f"No firmographic data found for case_id: {case_id}",
                "warnings": self._warnings
            }
    
    def _create_batch_success_response(self, batch_data: Dict[str, Optional[Dict[str, Any]]], case_ids: List[str]) -> Dict[str, Any]:
        """Create success response for batch case_id query."""
        records_found = sum(1 for data in batch_data.values() if data is not None)
        
        return {
            "success": True,
            "batch_data": batch_data,
            "records_found": records_found,
            "total_requested": len(case_ids),
            "warnings": self._warnings
        }
    
    def _create_error_response(self, error_message: str) -> Dict[str, Any]:
        """Create standardized error response matching output schema."""
        logger.error(error_message)
        return {
            "success": False,
            "data": None,
            "batch_data": {},
            "records_found": 0,
            "error": error_message,
            "warnings": self._warnings
        }


# PLATFORM INTEGRATION FUNCTION
def execute_tool(**kwargs) -> Dict[str, Any]:
    """Execute the MongoDB Firmographic Tool for platform integration."""
    with MongoFirmographicTool() as tool:
        return tool.run_sync(**kwargs)


# METADATA EXPORT
if __name__ == "__main__":
    tool_metadata = {
        "class_name": "MongoFirmographicTool",
        "name": MongoFirmographicTool.name,
        "description": MongoFirmographicTool.description,
        "version": "1.0",
        "requires_env_vars": MongoFirmographicTool.requires_env_vars,
        "dependencies": MongoFirmographicTool.dependencies,
        "uses_llm": MongoFirmographicTool.uses_llm,
        "structured_output": MongoFirmographicTool.structured_output,
        "input_schema": MongoFirmographicTool.input_schema,
        "output_schema": MongoFirmographicTool.output_schema,
        "response_type": MongoFirmographicTool.response_type,
        "direct_to_user": MongoFirmographicTool.direct_to_user,
        "respond_back_to_agent": MongoFirmographicTool.respond_back_to_agent,
        "database_config_uri": MongoFirmographicTool.database_config_uri,
    }
    
    print(json.dumps(tool_metadata, indent=2))