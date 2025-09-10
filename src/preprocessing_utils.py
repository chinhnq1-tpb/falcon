import pandas as pd
import numpy as np
from xlrd import xldate_as_datetime

def preprocess_function(df):
    return df
def preprocess_function_bctc_tt133(df):
    df["RPT_DT"] = pd.to_datetime(df["RPT_DT"], format = "%Y%m%d").dt.strftime("%Y-%m-%d")

    return df

def preprocess_visa031(table, process_date, cols_name_dict):
    # table["So giao dich"] = table['So giao dich'].apply(lambda x: '{0:.0f}'.format(x))
    # table.rename(columns = cols_name_dict, inplace = True)
    # table.insert(loc = 0, column = 'PROCESS_DATE', value = process_date)
    # table['CUSTOMER_ID'] = table['CUSTOMER_ID'].apply(lambda x: str(x).zfill(8) if len(x)<8 else str(x[-8:]) if x[0]=='A' else x)
    # table['danh_dau_khoan_reversal'] = table['danh_dau_khoan_reversal'].apply(lambda x: 1 if 'Yes' in x or 'yes' in x else 0)
    # table['card_number'] = table['card_number'].apply(lambda x: x.replace('*','x'))
    
    ## Modified 08/01/2025
    # table["sogd"] = table["sogd"].astype(int).astype(str)
    table.rename(columns = cols_name_dict, inplace = True)
    table.insert(loc = 0, column = 'PROCESS_DATE', value = process_date)
    table['CUSTOMER_ID'] = np.where(
        table['CUSTOMER_ID'].astype(str).str.len() < 8,
        table['CUSTOMER_ID'].astype(str).str.zfill(8),
        np.where(
            table['CUSTOMER_ID'].astype(str).str.startswith('A'),
            table['CUSTOMER_ID'].astype(str).str[-8:],
            table['CUSTOMER_ID']
        )
    )
    table['danh_dau_khoan_reversal'] = table['danh_dau_khoan_reversal'].astype(str).str.contains('Yes|yes', na=False).astype(float)
    table['card_number'] = table['card_number'].astype(str).str.replace('*', 'x', regex=False)
    table.drop(columns = 'STT', inplace = True)
    if 'Unnamed: 0' in table.columns:
        table.drop(columns = 'Unnamed: 0', inplace = True)
    table["ngay_giao_dich"] = table["ngay_giao_dich"].apply(lambda x: xldate_as_datetime(int(x), 0).strftime(format = "%m/%d/%Y") if len(str(x)) == 5 else x)
    table.columns = table.columns.str.lower()

    return table

def preprocess_mis076(table, process_date, cols_name_dict):
    table = table[list(cols_name_dict.keys())]
    table.rename(columns = cols_name_dict, inplace = True)
    table.insert(loc = 0, column = 'PROCESS_DATE', value = process_date)
    # table['customer_id'] = table['customer_id'].apply(lambda x: str(x).zfill(8) if len(x)<8 else str(x[1:]) if x[0]=='A' else x)
    # # table['danh_dau_khoan_reversal'] = table['danh_dau_khoan_reversal'].apply(lambda x: 1 if x == 'Yes' else 0)
    # table['card_number'] = table['card_number'].apply(lambda x: x.replace('*','x'))
    # table['branch_code'] = table['branch_code'].apply(lambda x: str(x).zfill(3) if len(x)<3 else x)

    ## Modified 08/01/2025
    
    table['customer_id'] = np.where(
        table['customer_id'].astype(str).str.len() < 8, 
        table['customer_id'].astype(str).str.zfill(8),
        np.where(
            table['customer_id'].astype(str).str.startswith('A'),
            table['customer_id'].astype(str).str[1:],
            table['customer_id']
        )
    )
    table['card_number'] = table['card_number'].str.replace('*', 'x', regex=False)
    # table['branch_code'] = table['branch_code'].astype(str).str.zfill(3)
    table['transaction_date'] = pd.to_datetime(table["transaction_date"], format='mixed').dt.date
    table['creation_date'] = pd.to_datetime(table["creation_date"], format='mixed').dt.date

    return table

def preprocess_mis035b(table):
    table["MIN_INT_REVN_DATE"] = pd.to_datetime(table["MIN_INT_REVN_DATE"], format="%d/%m/%Y %H:%M:%S")
    table["TOD_END_DATE"] = pd.to_datetime(table["TOD_END_DATE"], format="%d/%m/%Y %H:%M:%S")
    table.rename(columns = {"BACKUP_DATE": "PROCESS_DATE"}, inplace=True)
    return table
    
def preprocess_visa028(table, process_date):
    table["PROCESS_DATE"] = process_date
    #table['EXPIRE_DATE'] = pd.to_datetime(table['EXPIRE_DATE'], format='%d/%m/%Y').dt.strftime('%Y-%m-%d')
    table['customer_id'] = np.where(
            ((table['CUST_NO'].astype(str).str.startswith('A')) &  (table['CUST_NO'].astype(str).str.len() > 8)),
            table['CUST_NO'].astype(str).str[-8:],
            np.where(
        ((table['CUST_NO'].astype(str).str.startswith('A')) & (table['CUST_NO'].astype(str).str.len() < 8)),
        table['CUST_NO'].astype(str).str.replace('A', '').str.zfill(8),
        table['CUST_NO']
        )
        )
    columns_to_keep = ['PROCESS_DATE',
                         'CLIENT_CODE', 
                         'CARD_NUMBER', 
                         'CR_ACCOUNT_NBR', 
                         'CUST_NO', 
                         'CUST_NAME', 
                         'BRANCH_CODE', 
                         'CUST_AC_NO', 
                         'CARD_TYPE', 
                         'MA_CHUONG_TRINH', 
                         'CREDIT_LIMIT', 
                         'OPENING_DATE', 
                         'EXPIRE_DATE', 
                         'OD_COUNT_DAYS', 
                         'NHOM_NO_NEW', 
                         'HOT_CARD', 
                         'CARD_STATUS', 
                         'CUSTOMER_TYPE', 
                         'ACCOUNT_NUMBER', 
                         'TYPE', 
                         'Duno_saoke', 
                         'Duno_vuotHM', 
                         'Duno', 
                         'Tag_trano', 
                         'customer_id']
    return table[columns_to_keep]

def preprocessing_cl020(df, process_date, cols_name_list):
    df.drop("Unnamed: 0", inplace=True, axis=1)
    cols_name = df.columns
    for i, col_name in enumerate(cols_name):
        df.rename(columns={col_name: cols_name_list[i]}, inplace=True)
    
    df["PROCESS_DATE"] = process_date
    df["APPROVAL_DATE"] = pd.to_datetime(df['APPROVAL_DATE'])
    df['DANH_GIA_NGUON_THU'].replace(' ', np.nan, inplace=True)
    return df

def preprocessing_cl020_csv(df, cols_name_list, cols_name_used):
    df.rename(columns = cols_name_list, inplace=True)
    df["APPROVAL_DATE"] = pd.to_datetime(df['APPROVAL_DATE'], format="%d-%b-%y")
    df['DANH_GIA_NGUON_THU'].replace(' ', np.nan, inplace=True)

    return df[cols_name_used]

def preprocessing_toicb(df, name_dict):
    df['PROCESS_DATE'] = pd.to_datetime(df["MonthID"], format="%Y%m") + pd.offsets.MonthEnd(0)
    df.rename(columns=name_dict, inplace=True)
    cols_used = ["PROCESS_DATE", "COMPANY_ID", "CIF", "NII_Lending", "NFI", "NFI_Guarantee", "NFI_International_Payment", "NFX", "TOI"]
    return df[cols_used]

def preprocessing_cl021(df,cols_name_dict,use_cols):
    df.rename(columns=cols_name_dict, inplace=True)
    df = df[use_cols]
    # Định dạng cột CUSTOMER_ID thành text và có định dạng "000"
    df["CUSTOMER_ID"] = df["CUSTOMER_ID"].fillna(0).astype(int).astype(str).str.zfill(8)
    # Định dạng cột CUSTOMER_ID thành text và có định dạng "00000000"
    df["BRANCH_CODE"] = df["BRANCH_CODE"].fillna(0).astype(int).astype(str).str.zfill(3)
    # Định dạng RPT_DT và MOST_RECENT_OVERDUE_DT thành ngày không có giờ
    df["PROCESS_DATE"] = pd.to_datetime(df["PROCESS_DATE"]).dt.date
    df["DISBURSEMENT_DATE"] = pd.to_datetime(df["DISBURSEMENT_DATE"]).dt.date
    df["MATURING_DATE"] = pd.to_datetime(df["MATURING_DATE"]).dt.date
    df = df[df["CONTRACT_ID"].fillna("").str.strip() != "LẬP BIỂU"]
    
    return df

def preprocessing_cl109(df, cols_name_dict,use_cols):
    # Apply column rename mapping from cl109.json
    df.rename(columns=cols_name_dict, inplace=True)
    df = df[use_cols]
    # Format CUSTOMER_ID as text with 8-digit padding
    df["CUSTOMER_ID"] = df["CUSTOMER_ID"].astype(str).str.zfill(8)
    # Format date columns to date only (no time)
    df["RPT_DT"] = pd.to_datetime(df["RPT_DT"]).dt.date
    df["MOST_RECENT_OVERDUE_DT"] = pd.to_datetime(df["MOST_RECENT_OVERDUE_DT"]).dt.date

    return df
