import re
import pandas as pd
import os

def clean_and_export_csv(input_file_path, output_file_path):
    """
    Clean CL021 Excel file and export to CSV format.
    This function follows the same pattern as mis035b's clean_and_export_csv.
    
    Args:
        input_file_path (str): Path to input CL021 Excel file
        output_file_path (str): Path to output CSV file
    """ 
    
    # Extract date from filename
    file_name = os.path.basename(input_file_path)
    match = re.search(r'_(\d{8})', file_name)
    if match:
        date_str = match.group(1)  # e.g., "15012025"
        # Convert to "dd/mm/yyyy" format
        start_end = f"{date_str[:2]}/{date_str[2:4]}/{date_str[4:]}"
    else:
        raise Exception(f"Cannot detect date from filename: {file_name}")
    # Read Excel file with header at row 6 (header=5)
    df = pd.read_excel(input_file_path, header=5, engine="openpyxl")
    # Drop first column if not needed
    df = df.drop(df.columns[0], axis=1)
    # Add PROCESS_DATE column based on extracted date
    df["PROCESS_DATE"] = pd.to_datetime(start_end, format="%d/%m/%Y")
    # Export to CSV
    df.to_csv(output_file_path, index=False, encoding='utf-8')
    print(f"✓ CL021 data cleaned and exported to {output_file_path}")
    print(f"✓ Processed {df.shape[0]} records with {df.shape[1]} columns")
    
