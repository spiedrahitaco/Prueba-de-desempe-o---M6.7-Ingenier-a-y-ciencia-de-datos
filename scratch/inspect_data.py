import pandas as pd

def inspect():
    print("Inspecting data.csv...")
    df1 = pd.read_csv('data/raw/data.csv', encoding='latin1', nrows=5)
    print("Columns:", df1.columns.tolist())
    print(df1.head(2))
    
    print("\nInspecting online_retail_II.xlsx...")
    # Read the first sheet, first 5 rows
    df2 = pd.read_excel('data/raw/online_retail_II.xlsx', nrows=5)
    print("Columns:", df2.columns.tolist())
    print(df2.head(2))

if __name__ == "__main__":
    inspect()
