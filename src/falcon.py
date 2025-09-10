import pandas as pd
import logging
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed, ProcessPoolExecutor
from .db import create_sql_server_engine
import multiprocessing
from tqdm import tqdm
import os

def _init_worker_engine(db_config, fast_executemany):
    global _worker_engine
    _worker_engine = create_sql_server_engine(db_config)
    if fast_executemany:
        # Set fast_executemany on a connection immediately so it stays enabled
        with _worker_engine.connect() as conn:
            conn.connection.fast_executemany = True

def load_chunk_to_db(chunk, tgt_table, sql_engine):
    """
    Loads a chunk of data into the specified SQL Server table using the provided SQLAlchemy engine.

    Parameters:
    - chunk (pandas.DataFrame): The data chunk to be loaded into the database.
    - tgt_table (str): The name of the target SQL Server table.
    - sql_engine (sqlalchemy.engine.Engine): SQLAlchemy engine connected to the target database.

    Returns:
    - tuple: (str: result message, bool: error flag)
        - result message (str): Success or error message indicating the outcome of the operation.
        - error flag (bool): False if the operation succeeded, True if an exception occurred.
    """
    error = False
    try:
        chunk.to_sql(tgt_table, sql_engine, if_exists='append', index=False)
        return f"Successfully loaded a chunk of {len(chunk)} rows into table {tgt_table}.", error
    except Exception as e:
        error = True
        return f"Error loading chunk to {tgt_table}: {e}", error

def process_helper(chunk, tgt_table, preprocess_function, preprocess_params):
    """
    Processes a data chunk using a specified preprocessing function and loads the result into a target database table.
    Args:
        chunk (Any): The data chunk to be processed.
        tgt_table (str): The name of the target table in the database where the processed data will be loaded.
        preprocess_function (Callable): The function used to preprocess the data chunk.
        preprocess_params (dict): A dictionary of parameters to pass to the preprocessing function.
        db_config (dict): Database configuration parameters required to create the SQL engine.
    Returns:
        tuple: A tuple (re, error) where 're' is the result of the load operation and 'error' contains any error information.
    """
    global _worker_engine
    try:
        chunk = pd.DataFrame.from_dict(chunk)
        processed_chunk = preprocess_function(chunk, **preprocess_params)
        # Use the global engine created in the initializer
        return load_chunk_to_db(processed_chunk, tgt_table, _worker_engine)
    except Exception as e:
        return f"Error in processing/loading chunk: {e}", True
    

class FalconLight:
    def __init__(self, db_config, windows_auth=True):
        """
        Initialize the ETL class with a target database connection.

        Parameters:
        - db_config (dict): Configuration dictionary for the target database connection.
        - windows_auth (bool, optional): If True, uses Windows Authentication for the database connection. Defaults to True.
        """
        self.engine = create_sql_server_engine(db_config, use_windows_auth=windows_auth)
        # Enable fast_executemany for improved bulk insert performance
        with self.engine.connect() as conn:
            conn.connection.fast_executemany = True

    def load_chunk_to_db(self, chunk, tgt_table):
        """
        Load a single chunk of data into the specified SQL Server table.

        Parameters:
        - chunk (pandas.DataFrame): The chunk of data to be loaded into the database.
        - tgt_table (str): The name of the target SQL Server table.

        Returns:
        - tuple: (str: result message, bool: error flag)
        """
        error = False
        try:
            # Use pandas to_sql to append the chunk to the target table
            chunk.to_sql(tgt_table, self.engine, if_exists='append', index=False)
            return f"Successfully loaded a chunk of {len(chunk)} rows into table {tgt_table}.", error
        except Exception as e:
            error = True
            return f"Error loading chunk to {tgt_table}: {e}", error

    def launch(self, file_path, tgt_table, preprocess_function, table_config, encoding, file_type='csv', preprocess_params=None, chunksize=1000, max_workers=8, excel_params={}):
        """
        Run the ETL process for a local file to a SQL Server target table in chunks.

        Parameters:
        - file_path: Path to the source file (CSV or Excel).
        - tgt_table: Target SQL Server table name.
        - preprocess_function: Preprocessing function to be applied to each chunk.
        - table_config: Datatype configuration for each column.
        - encoding: Encoding format of the file (e.g., 'utf-8').
        - file_type: Type of the file ('csv' or 'excel').
        - chunksize: Number of rows to read per chunk.
        - preprocess_params: Dictionary of additional arguments for the preprocess_function.
        """
        if not max_workers:
            max_workers = multiprocessing.cpu_count()  # Dynamically allocate workers
        
        if preprocess_params is None:
            preprocess_params = {}  # Ensure preprocess_params is a dictionary
        
        try:
            start_time = datetime.now()
            logging.info(f"Starting ETL process for file: {file_path}")

            # Read the file in chunks and process each chunk
            if file_type == 'csv':
                data = pd.read_csv(file_path, encoding=encoding, dtype=table_config, low_memory=False)
            elif file_type == 'excel':
                data = pd.read_excel(file_path, dtype=table_config, **excel_params)
            else:
                logging.error(f"Unsupported file type: {file_type}. Supported types are 'csv' and 'excel'.")
                return

            # Apply preprocessing function to the chunk
            data = preprocess_function(data, **preprocess_params)
                
            # Load processed chunk into the database
            self.load_chunk_to_db(data, tgt_table)

            finish_time = datetime.now()
            logging.info(f"ETL process finished for file {file_path}. Total time: {finish_time - start_time}")
            print(f"ETL process finished for file {file_path}. Total time: {finish_time - start_time}")
        except Exception as e:
            logging.error(f"Error during ETL process: {e}")
            raise


class Falcon09:
    """
    Falcon09 is an ETL (Extract, Transform, Load) utility class designed for efficient, multithreaded import of Medium CSV files into a SQL Server database. It supports preprocessing of data chunks, fast bulk inserts, and flexible authentication.
    Attributes:
        engine (sqlalchemy.engine.Engine): SQLAlchemy engine for the target SQL Server database.
    Methods:
        __init__(db_config, windows_auth=True):
            Initializes the Falcon09 ETL class with a database connection and optional fast bulk insert support.
        load_chunk_to_db(chunk, tgt_table):
            Loads a single pandas DataFrame chunk into the specified SQL Server table.
        threading_helper(chunk, tgt_table, preprocess_function, preprocess_params):
            Applies a preprocessing function to a data chunk and loads the processed chunk into the database.
        launch(file_path, tgt_table, preprocess_function, table_config, encoding, chunksize, max_workers=None, preprocess_params=None):
            Orchestrates the ETL process: reads a CSV file in chunks, preprocesses each chunk, and loads them into the database using multithreading.
    """
    def __init__(self, db_config, windows_auth=True):
        """
        Initialize the ETL class with a target database connection.

        Parameters:
        - db_config (dict): Configuration dictionary for the target database connection.
        - windows_auth (bool, optional): If True, uses Windows Authentication for the database connection. Defaults to True.
        """
        self.engine = create_sql_server_engine(db_config, use_windows_auth=windows_auth)

        # Enable fast_executemany for improved bulk insert performance
        with self.engine.connect() as conn:
            conn.connection.fast_executemany = True

    def load_chunk_to_db(self, chunk, tgt_table):
        """
        Load a single chunk of data into the specified SQL Server table.

        Parameters:
        - chunk (pandas.DataFrame): The chunk of data to be loaded into the database.
        - tgt_table (str): The name of the target SQL Server table.

        Returns:
        - tuple: (str: result message, bool: error flag)
        """
        error = False
        try:
            # Use pandas to_sql to append the chunk to the target table
            chunk.to_sql(tgt_table, self.engine, if_exists='append', index=False)
            return f"Successfully loaded a chunk of {len(chunk)} rows into table {tgt_table}.", error
        except Exception as e:
            error = True
            return f"Error loading chunk to {tgt_table}: {e}", error

    def threading_helper(self, chunk, tgt_table, preprocess_function, preprocess_params):
        """
        Processes a data chunk using a specified preprocessing function and loads the processed chunk into a database table.

        Parameters:
        - chunk: The data chunk to be processed (e.g., a DataFrame).
        - tgt_table (str): The target database table.
        - preprocess_function (callable): The function to preprocess the data chunk.
        - preprocess_params (dict): Additional keyword arguments for the preprocessing function.

        Returns:
        - tuple: (str: result message, bool: error flag)
        """
        # Apply preprocessing to the chunk before loading
        try:
            processed_chunk = preprocess_function(chunk, **preprocess_params)
            return self.load_chunk_to_db(processed_chunk, tgt_table)
        except Exception as e:
            return f"Error processing/loading chunk: {e}", True

    def launch(
        self, 
        file_path, 
        tgt_table, 
        preprocess_function, 
        table_config, 
        encoding, 
        chunksize, 
        max_workers=None, 
        preprocess_params=None
    ):
        """
        Launches an ETL (Extract, Transform, Load) process for importing data from a CSV file into a target table with multithreading.

        Parameters:
        - file_path (str): Path to the CSV file to be processed.
        - tgt_table (str): Target table for the imported data.
        - preprocess_function (callable): Function to preprocess each data chunk before import.
        - table_config (dict): Dictionary specifying data types for each column.
        - encoding (str): Encoding of the CSV file (e.g., 'utf-8').
        - chunksize (int): Number of rows per data chunk to process at a time.
        - max_workers (int, optional): Maximum number of worker threads to use. Defaults to None.
        - preprocess_params (dict, optional): Additional parameters for the preprocessing function. Defaults to None.

        Returns:
        - None
        """
        if preprocess_params is None:
            preprocess_params = {}

        try:
            start_time = datetime.now()
            logging.info(f"Starting ETL process for file: {file_path}")
            num_obs = 0
            num_imported = 0

            try:
                # Read the CSV file in chunks to avoid memory issues with large files
                data_chunks = pd.read_csv(
                    file_path,
                    encoding=encoding,
                    iterator=True,
                    chunksize=chunksize,
                    dtype=table_config,
                    low_memory=False,
                    memory_map=False,
                )
            except Exception as e:
                logging.error(f"Error occurred while loading the data file: {e}")
                return

            # Use ThreadPoolExecutor for parallel processing of chunks
            with ThreadPoolExecutor(max_workers=max_workers or os.cpu_count()) as executor:
                futures = []
                for i, chunk in enumerate(tqdm(data_chunks, desc="Importing", unit="chunk")):
                    # Submit each chunk to the thread pool for processing and loading
                    future = executor.submit(
                        self.threading_helper,
                        chunk,
                        tgt_table,
                        preprocess_function,
                        preprocess_params,
                    )
                    futures.append((future, len(chunk), i+1))
                    num_obs += len(chunk)
                # Collect results and log progress/errors
                for future, chunk_len, chunk_num in futures:
                    try:
                        re = future.result()
                        if re[1]:
                            logging.error(f"Chunk number {chunk_num} failed: {re[0]}")
                        else:
                            logging.info(f"Chunk number {chunk_num} succeeded")
                            num_imported += chunk_len
                    except Exception as e:
                        logging.error(f"Error occurred while loading a chunk: {e}")

            finish_time = datetime.now()
            logging.info(
                f"ETL process finished for file {file_path}. Total time: {finish_time - start_time}. Number Observations Imported: {num_imported} out of {num_obs}"
            )
        except Exception as e:
            logging.error(f"Error during ETL process: {e}")

class FalconHeavy:
    """
    FalconHeavy is an ETL (Extract, Transform, Load) utility class designed for efficient, parallelized import of large CSV files into a SQL Server database using multiprocessing. It supports preprocessing of data chunks, fast bulk inserts, and flexible authentication.

    Attributes:
        engine (sqlalchemy.engine.Engine): SQLAlchemy engine for the target SQL Server database.

    Methods:
        __init__(db_config, windows_auth=True):
            Initializes the FalconHeavy ETL class with a database connection and optional fast bulk insert support.

        launch(
            file_path,
            tgt_table,
            preprocess_function,
            table_config,
            db_config,
            encoding,
            chunksize,
            max_workers=None,
            preprocess_params=None,
        ):
            Orchestrates the ETL process: reads a CSV file in chunks, preprocesses each chunk, and loads them into the database using multiprocessing.
    """
    def __init__(self, db_config, windows_auth=True):
        """
        Initialize the ETL class with a target database connection.

        Parameters:
        - db_config (dict): Configuration dictionary for the target database connection.
        - windows_auth (bool, optional): If True, uses Windows Authentication for the database connection. Defaults to True.
        """
        self.engine = create_sql_server_engine(db_config, use_windows_auth=windows_auth)
        with self.engine.connect() as conn:
            conn.connection.fast_executemany = True

    def launch(
        self,
        file_path,
        tgt_table,
        preprocess_function,
        table_config,
        db_config,
        encoding,
        chunksize,
        max_workers=None,
        preprocess_params=None,
        fast_executemany=True
    ):
        """
        Launches an ETL (Extract, Transform, Load) process for importing data from a CSV file into a target database table.
        Parameters:
            file_path (str): Path to the CSV file to be processed.
            tgt_table (str): Name of the target database table for data import.
            preprocess_function (callable): Function to preprocess each data chunk before loading.
            table_config (dict): Dictionary specifying column data types for reading the CSV file.
            db_config (dict): Database configuration parameters required for data loading.
            encoding (str): Encoding format used to read the CSV file.
            chunksize (int): Number of rows per data chunk to process at a time.
            max_workers (int, optional): Maximum number of worker processes to use for parallel processing. Defaults to None (uses the number of processors on the machine).
            preprocess_params (dict, optional): Additional parameters to pass to the preprocess_function. Defaults to None.
        Returns:
            None
        Logs:
            - Start and finish times of the ETL process.
            - Number of observations processed and successfully imported.
            - Errors encountered during file loading, chunk processing, or the overall ETL process.
        """
        if preprocess_params is None:
            preprocess_params = {}

        try:
            start_time = datetime.now()
            logging.info(f"Starting ETL process for file: {file_path}")
            num_obs = 0
            num_imported = 0

            try:
                # Read the CSV file in chunks to avoid memory issues with large files
                data_chunks = pd.read_csv(
                    file_path,
                    encoding=encoding,
                    iterator=True,
                    chunksize=chunksize,
                    dtype=table_config,
                    low_memory=False,
                    memory_map=False,
                )
            except Exception as e:
                logging.error(f"Error occurred while loading the data file: {e}")
                return

            # Use multiprocessing to process and load each chunk in parallel
            with ProcessPoolExecutor(
                max_workers=max_workers,
                initializer=_init_worker_engine,
                initargs=(db_config, fast_executemany),
            ) as executor:
                futures = []
                for i, chunk in enumerate(tqdm(data_chunks, desc="Importing", unit="chunk")):
                    # Convert chunk to dict for pickling (ProcessPoolExecutor requirement)
                    chunk_dict = chunk.to_dict(orient="list")
                    future = executor.submit(
                        process_helper,
                        chunk_dict,
                        tgt_table,
                        preprocess_function,
                        preprocess_params,
                    )
                    futures.append((future, len(chunk), i+1))
                    num_obs += len(chunk)
                # Collect results and log progress/errors
                for future, chunk_len, chunk_num in futures:
                    try:
                        re = future.result()
                        if re[1]:
                            logging.error(f"Chunk number {chunk_num} failed: {re[0]}")
                        else:
                            logging.info(f"Chunk number {chunk_num} succeeded")
                            num_imported += chunk_len
                    except Exception as e:
                        logging.error(f"Error occurred while loading a chunk: {e}")

            finish_time = datetime.now()
            logging.info(
                f"ETL process finished for file {file_path}. Total time: {finish_time - start_time}. Number Observations Imported: {num_imported} out of {num_obs}"
            )

        except Exception as e:
            logging.error(f"Error during ETL process: {e}")
