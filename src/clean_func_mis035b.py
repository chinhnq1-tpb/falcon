import re

def clean_and_export_csv(input_file_path, output_file_path):
    # Open the file and read the lines
    with open(input_file_path, 'r', encoding='utf-8') as file:
        lines = file.readlines()

    # Clean the lines by removing the `=""` pattern
    cleaned_lines = [re.sub(r'""=', '', line) for line in lines]

    # Write the cleaned data to a new CSV file
    with open(output_file_path, 'w', encoding='utf-8') as output_file:
        output_file.writelines(cleaned_lines)

    # Confirm the operation
    print(f"Data cleaned and exported to {output_file_path}")