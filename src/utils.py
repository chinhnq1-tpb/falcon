from datetime import datetime, timedelta, date
import logging
import shutil
import gzip
import os
import pandas as pd

def get_process_date():
    """
    Get the last day of the previous month.

    This function calculates the last day of the previous month based on the current date.
    
    Returns:
        datetime.date: The last day of the previous month.
    """
    # Get the current date
    today = datetime.today()

    # Find the first day of the current month
    first_day_of_this_month = today.replace(day=1)

    # Subtract one day to get the last day of the previous month
    last_day_of_last_month = first_day_of_this_month - timedelta(days=1)

    return last_day_of_last_month.date()

def find_files(path, file_extension=".csv"):
    paths = []  # List to store CSV file paths

    # Check if the current path is a directory
    if os.path.isdir(path):
        # If the directory is empty, return the empty list immediately
        if not os.listdir(path):  # Check if the directory is empty
            return paths
        
        # Recursively search through the directory
        for item in os.listdir(path):
            # Join the path with the current item (subdirectory or file)
            full_path = os.path.join(path, item)
            paths.extend(find_files(full_path, file_extension))  # Recursively call the function and extend the list
    elif path.endswith(file_extension):  # If it is a CSV file, add to the list
        paths.append(path)

    return paths

def get_file_path(main_path, date="01"):
    """
    Retrieve the file path for a specific folder and subfolder structure.

    This function searches for a folder in the given `main_path` whose name ends with the specified `date`.
    It then navigates into the folder and its first subfolder to find the first file.

    Args:
        main_path (str): The main directory path to search in.
        date (str): The date string (default is "01") to match the folder name.

    Returns:
        str: The full path to the file if found, or "File not found" if no matching file is located.
    """
    data_path_list = []
    folder_list = os.listdir(main_path)
    for folder in folder_list:
        if folder[-2:] == date:
            new_path = os.path.join(main_path, folder)
            data_path_list.extend(find_files(new_path))
        else:
            continue
    return data_path_list


def compress_csv(source_file_path, destination_folder):
    if os.path.exists(source_file_path):
        # Get the base name of the original file without extension
        file_name = os.path.basename(source_file_path)
        compressed_file_path = os.path.join(destination_folder, f"{file_name}.gz")  # Add .csv.gz extension

        # Compress the file
        with open(source_file_path, 'rb') as f_in:
            with gzip.open(compressed_file_path, 'wb') as f_out:
                shutil.copyfileobj(f_in, f_out)
        
        print(f"File compressed and saved to {compressed_file_path}")
        
        # Optionally, delete the original uncompressed file after compression
        os.remove(source_file_path)
        print(f"Original file deleted: {source_file_path}")
    else:
        print(f"Source file not found: {source_file_path}")
        

def if_partition_imported(sql_engine, table, file_path=None, col_name=None, process_date=None):
    # Get table's schema
    possible_date_cols = ["PROCESS_DATE", "process_date", "RPT_DT", "rpt_dt", "BACKUP_DATE", "backup_date"]
    query = f"SELECT TOP 1 * FROM {table}"
    columns_name = pd.read_sql(query, con=sql_engine).columns
    for col in columns_name:
        if col in possible_date_cols:
            table_date_col = col
            break
        else:
            table_date_col = False
    if table_date_col == False:
        logging.info("No date columns valid")    
        exit()
    # Get max date in table
    query = f"SELECT MAX({table_date_col}) FROM {table}"
    max_date = pd.read_sql(query, con=sql_engine).values[0][0]
    if isinstance(max_date, date) or isinstance(max_date, datetime):
        max_date = max_date.strftime('%Y-%m-%d')
    elif isinstance(max_date, str):
        max_date = max_date.strip()

    if file_path:
        df_date = pd.read_csv(file_path, nrows=1)[col_name].values[0]
        if isinstance(df_date, date) or isinstance(df_date, datetime):
            df_date = df_date.strftime('%Y-%m-%d')
        elif isinstance(df_date, str):
            df_date = df_date.strip()
        else:
            raise
        result = (df_date <= max_date)
    elif process_date:
        if isinstance(process_date, date) or isinstance(process_date, datetime):
            result = (max_date <= process_date.strftime('%Y-%m-%d'))
        elif isinstance(process_date, str):
            result = (process_date <= max_date)

    return result, max_date

