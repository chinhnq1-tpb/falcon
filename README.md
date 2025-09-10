# ETL Framework for Non-complex Tabular Data

## Overview
Framework designed for structured and reproducible developement of ETL Scripts build on top of Pandas Library.

## Requirements
- Uses ``bscore_mortgage`` Anaconda enviroment on Jump server.
  
## Instructions
The framework involved around three main steps: Write a preprocessing function, create new folders for storing staging and imported data on server jump, finally write configuration files storing infomation about the table.

- **Step 1: Write preprocessing functions**
Write a function that has the following format, then store it in the directory ``utils/preprocessing_utils.py``
```python
def preprocessing_tablename(table: pd.DataFrame, **parameters) -> pd.DataFrame:
    """
    Preprocess a pandas DataFrame by performing a series of transformations based on the provided parameters.
    
    This function can be used to clean the table, rename columns, drop columns, or filter rows, based on the 
    passed arguments in **parameters. If no preprocessing steps are provided, the original table is returned.
    """

    # Preprocessing the table here

    return cleaned_table
```
Example a preprocessing function for CL020 table
```python
def preprocessing_cl020_csv(df, cols_name_list, cols_name_used):

    df.rename(columns = cols_name_list, inplace=True)
    df["APPROVAL_DATE"] = pd.to_datetime(df['APPROVAL_DATE'], format="%d-%b-%y")
    df['DANH_GIA_NGUON_THU'].replace(' ', np.nan, inplace=True)

    return df[cols_name_used]
```

- **Step 2: Create new folders for staging and imported tables**
The default directories are on the jump server
Staging: ``E:/ChinhNQ1/DATA/staging_data``
Imported: ``E:/ChinhNQ1/DATA/imported_data``
Example for staging path ``E:/ChinhNQ1/DATA/staging_data\cl020``

- **Step 3: Write configuration files**
There are three config files: One for database, one containings ETL parameters, the other contains datatype for each columns of the table. They have the following format and location:
1. Database config (``/configs``)
```python
{
    "server": "database's server name",
    "database": "schema in the database",
    "user": "user name",
    "password": "password"
}
```
Example config for MSSQL Database on jump server
```python
{
    "server": "VM-DC-JUMPSRV77\\IFRS9",
    "database": "EWS_CORP",
    "user": "rdm_admin",
    "password": "2024#tpb"
}
```
2. ETL Parameters config (``/configs/import_configs``)
```python
{
    "main_path": #Staging directory from step 2,
    "imported_path": #Imported directory from step 2,
    "target_table": #Table name in the database,
    "preprocess_params": {"**parameters"}, #A dict containing parameters of the processing function, with keys equals the name of the param, and values equals the value of that param
    "encoding": "utf-8",
    "chunksize": #Size of each data chunk,
    #Add more if needed
}
```
Example config for table VISA031
```python
{
    "staging_path": "E:/ChinhNQ1/DATA/staging_data/visa031",
    "imported_path": "E:/ChinhNQ1/DATA/imported_data/visa031",
    "target_table": "VISA031_SV",
    "preprocess_params": {
                            "cols_name_dict": {
                                "sogd": "so_giao_dich",
                                "date": "ngay_giao_dich",
                                "sothe": "card_number",
                                "cardtype": "card_type",
                                "trangthaithe": "card_status",
                                "stkthe": "account_number",
                                "sotien": "so_tien_tra_no",
                                "acronym": "ma_acronym",
                                "magd": "ma_gd",
                                "motagd": "mo_ta_gd",
                                "reversal": "danh_dau_khoan_reversal",
                                "cif": "CUSTOMER_ID",
                                "tenKH": "cust_name"
                            }},
    "encoding": "utf-8",
    "chunksize": 10000
}
```
3. Columns datatype config (``/configs/table_configs``)
```python
{
    "dtype": {"Col_Name_1":"Datatype",
            "Col_Name_2":"Datatype",
            #Add more if needed
            }
}
```
Example config for table MIS035B
```python
{
    "dtype": {
        "BRANCH_CODE": "str",
        "CIF": "str",
        "CUST_AC_NO": "str",
        "MA_CHUONG_TRINH": "str",
        "MIS_CODE": "str",
        "GLCODE": "str",
        "CUST_CLASSIFICATION": "str",
        "SAN_PHAM_CU_THE": "str"
    }
}
```
- **Step 4: Putting it all together**
Using a python script, we can put all components together. A basic script should looks something like  this
```python
import json
from utils.preprocessing_utils import preprocessing_toicb
from utils.falcon import FalconLight

# Step 1
## Load All Configuration Files
with open("configs/db_ews_corp_config.json") as file:
    db_config = json.load(file) # Database config file
    
with open("configs/table_configs/toi_cb_info.json", encoding="utf-8") as file:
    table_config = json.load(file) # Datatype config file
    
with open("configs/import_configs/toi_cb.json", encoding="utf-8") as file:
    import_config = json.load(file) # ETL parameters config file

# Step 2
## Init ETL Object
etl = FalconLight(db_config, fast_executemany = import_config["fast_executemany"])

## Import
etl.launch(file_path = import_config["path"], 
        tgt_table = import_config["target_table"],
        preprocess_function = preprocessing_toicb, #Include the processing function here
        table_config = table_config["dtype"],
        encoding = import_config["encoding"],
        file_type = import_config["file_type"],
        preprocess_params = import_config["preprocess_params"],
        chunksize = import_config["chunksize"])
```
## ETL Object
Here are all ETL Objects currently available
<table>
    <tr>
        <th>Name</th>
        <th>Use Case</th>
    </tr>
    <tr>
        <td><a href="#falconlight">FalconLight</a></td>
        <td>Best for small excel and csv files (Less than 100MB)</td>
    </tr>
    <tr>
        <td><a href="#falcon09">Falcon09</td>
        <td>Best for medium csv files (Around 500MB)</td>
    </tr>
    <tr>
        <td><a href="#falconheavy">FalconHeavy</td>
        <td>Best for large csv files (Above 1GB)</td>
    </tr>
    <tr>
        <td><a href="#falcon22">Falcon22</td>
        <td>Move data from one DB to another</td>
    </tr>
</table>

### `FalconLight`
```python
## Init ETL Object
etl = FalconLight(db_config) # Database config

## Import
etl.launch(file_path = import_config["path"],
        tgt_table = import_config["target_table"],
        preprocess_function = preprocessing_toicb, #Include the processing function here
        table_config = table_config["dtype"],
        encoding = import_config["encoding"],
        file_type = import_config["file_type"], # excel or csv
        preprocess_params = import_config["preprocess_params"],
        chunksize = import_config["chunksize"],
        excel_params = {}) # Support additional params for reading excel file using pd.read_excel function
```

### `Falcon09`
```python
## Init ETL Object
etl = Falcon09(db_config) # Database config

## Import
etl.launch(file_path = output_path, 
        tgt_table = import_config["target_table"],
        preprocess_function = preprocess_mis035b, # Include preprocessing function here
        table_config = table_config["dtype"],
        encoding = import_config["encoding"],
        preprocess_params = import_config["preprocess_params"],
        chunksize = import_config["chunksize"])
```
### `FalconHeavy`
```python
## Init ETL Object
etl = FalconHeavy(db_config, windows_auth=True) # Database config

## Import
etl.launch(file_path = data_path, 
        tgt_table = import_config["target_table"],
        preprocess_function = preprocess_visa031, # Include preprocessing function here
        table_config = table_config["dtype"],
        db_config=db_config,
        encoding = import_config["encoding"],
        preprocess_params = import_config["preprocess_params"],
        chunksize = import_config["chunksize"])
```
### `Falcon22`