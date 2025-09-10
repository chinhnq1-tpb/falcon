SET TEMP=E:\ChinhNQ1\tmp
SET TMP=E:\ChinhNQ1\tmp

CALL C:\ProgramData\Anaconda3\Scripts\activate.bat C:\ProgramData\Anaconda3\envs\env_mortgage
E:
CALL cd E:\a_ChinhNQ1\1_monthly\ETL_dev
set PYTHONPATH=.
python scripts/mis035b.py --date 01
python scripts/cl020_csv.py --date 02
python scripts/visa028.py
python scripts/visa031.py
python scripts/cl021.py
python scripts/cl109.py
